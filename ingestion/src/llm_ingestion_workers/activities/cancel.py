"""``await_closed``: the one activity that uses the Temporal client (LLD 8.5, IWC-5 to 8, IWD-3).

It describes each workflow id and answers ``ok``/``closed`` only when every one is closed. Anything
it cannot be sure of is *not closed*: an erase or a supersession that read a failed lookup as
"closed" would delete under a workflow that still runs (IW-4). The rules, from the server's own
answers:

* a closed status (completed, failed, cancelled, terminated, timed out) is closed;
* a running workflow, a continued-as-new one (its next run is the live one) and an unknown status
  are open;
* an RPC ``NOT_FOUND`` is closed **only** when the server says it is the workflow that is not
  found. A missing namespace is the same status with another detail and is raised, as is every
  other error (unavailable, permission denied, deadline, a wrong address).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterable

from temporalio import activity
from temporalio.api.enums.v1 import WorkflowExecutionStatus
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from llm_ingestion_workers.activities._beat import interval_of, pumping
from llm_ingestion_workers.activities._guard import run_activity
from llm_ingestion_workers.errors import CANCEL_ID, WAIT_ID
from llm_ingestion_workers.tuning import CANCEL_ACK_TIMEOUT_SECONDS
from llm_ingestion_workers.types import Outcome

CLOSED = "closed"
ACK_TIMEOUT = "ack_timeout"
POLL_SECONDS = 1.0
# The detail the server attaches to "no such workflow". "No such namespace" is a different type.
WORKFLOW_NOT_FOUND = "type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure"
CLOSED_STATUSES = frozenset(
    {
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED,
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED,
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED,
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
    }
)


def error_means_closed(status: RPCStatusCode, detail_types: Iterable[str]) -> bool:
    """IWC-8: only "no such workflow id" reads as closed; every other error is raised."""
    return status == RPCStatusCode.NOT_FOUND and WORKFLOW_NOT_FOUND in set(detail_types)


def status_means_closed(status: int | None) -> bool:
    """A described workflow is closed only in a status that cannot run again under this id."""
    return status in CLOSED_STATUSES


class CancelActivities:
    """``await_closed``, over the worker's own client (the one the pod connected with)."""

    def __init__(
        self,
        client: Client,
        *,
        ack_timeout_s: float = CANCEL_ACK_TIMEOUT_SECONDS,
        poll_s: float = POLL_SECONDS,
    ) -> None:
        self._client = client
        self._ack_timeout_s = (
            ack_timeout_s  # tests shorten it; the default is ING cancel.ack_timeout_s
        )
        self._poll_s = poll_s

    async def _is_closed(self, workflow_id: str) -> bool:
        try:
            described = await self._client.get_workflow_handle(workflow_id).describe()
        except RPCError as e:
            if error_means_closed(e.status, (d.type_url for d in e.grpc_status.details)):
                return True
            raise
        return status_means_closed(described.raw_description.workflow_execution_info.status)

    async def _wait(self, workflow_ids: list[str]) -> Outcome:
        if not workflow_ids or not all(
            CANCEL_ID.fullmatch(i) or WAIT_ID.fullmatch(i) for i in workflow_ids
        ):
            raise ValueError("a workflow id is outside the known shapes")  # to the guard
        deadline = time.monotonic() + self._ack_timeout_s
        open_ids = list(workflow_ids)
        while True:
            still = []
            for wid in open_ids:
                if not await self._is_closed(wid):
                    still.append(wid)
            open_ids = still
            if not open_ids:
                return Outcome(kind="ok", code=CLOSED)
            if time.monotonic() >= deadline:
                return Outcome(kind="wait", code=ACK_TIMEOUT, counts={"open": len(open_ids)})
            await asyncio.sleep(self._poll_s)

    @activity.defn(name="await_closed")
    async def await_closed(self, workflow_ids: list[str]) -> Outcome:
        """``ok``/``closed`` when every id is closed, ``wait``/``ack_timeout`` when time ran out.

        A lookup that fails raises the guard's ``Unclassified`` failure (type only, never the
        server's text); the workflow reads that as not closed (LLD 8.5). It beats in the
        background, so a slow server never makes the 15 s heartbeat timeout fire.
        """
        return await pumping(
            lambda: run_activity(lambda: self._wait(workflow_ids)), interval_of("await_closed")
        )
