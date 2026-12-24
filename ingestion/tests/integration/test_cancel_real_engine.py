"""W5.4 on the real thing: a real ingest workflow is cancelled and its version superseded.

Real Postgres 19 with row security, real Qdrant, the real engine, a real Temporal dev server and
the real ``await_closed`` on the real client. Nothing is scripted. R&G is a closed port, so a
received version really holds on ``rg_unavailable``, which is a real running workflow to cancel.
The canceller is a workflow of the test's own (``cancel_probe.CancelAndSupersede`` calling the real
``workflows.cancel`` helpers), because ``embed_store``, which returns ``cancel_ids``, does not exist
in the engine yet. With ``RECORD_HISTORIES=1`` the cancelled run's history is written for replay.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import CancelledError

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.queues import INGEST_QUEUE
from tests.integration.stack import Doc, Stack
from tests.integration.support_cancel import cancel_workers
from tests.integration.support_ingest import ingest_input, local_server, record, start_ingest
from tests.workflow.cancel_probe import CancelAndSupersede

pytestmark = pytest.mark.integration
SCHEDULED_BEFORE_THE_CANCEL = {
    "version_state",
    "admit_version",
    "resolve_collection",
    "record_hold",
}


async def until_held(stack: Stack, d: Doc, v: uuid.UUID) -> None:
    acts = ControlActivities(EngineApi(stack.engine.context))
    for _ in range(150):
        await asyncio.sleep(0.1)
        if (await acts.version_state(str(d.tenant), str(v))).stage == "rg_unavailable":
            return
    pytest.fail("the version never held on rg_unavailable")


async def scheduled(handle) -> list[str]:  # type: ignore[no-untyped-def]
    return [
        e.activity_task_scheduled_event_attributes.activity_type.name
        for e in (await handle.fetch_history()).events
        if e.HasField("activity_task_scheduled_event_attributes")
    ]


async def test_a_held_ingest_is_cancelled_awaited_and_its_version_superseded(stack: Stack) -> None:
    d = await stack.doc()
    low = await stack.version(d, 1, "received", placed=False)
    high = await stack.version(d, 2)
    await stack.make_indexed(d, high, 2, 2)
    async with local_server() as env, cancel_workers(env.client, stack):
        ingest = await start_ingest(env.client, ingest_input(d, low))
        await until_held(stack, d, low)
        assert await stack.state(d, low) == "received"

        done = await env.client.execute_workflow(
            CancelAndSupersede.run,
            args=[str(d.tenant), f"ingest:{low}:0", "trace-wg"],
            id=f"canceller-{low}",
            task_queue=INGEST_QUEUE,
        )
        assert done == "ok"
        with pytest.raises(WorkflowFailureError) as e:
            await ingest.result()
        assert isinstance(e.value.cause, CancelledError), "IWC-4: Cancelled, not failed"
        await record(ingest, "ingest_cancelled_in_hold")
        # IWC-2: nothing was written on the way out, no quarantine and no hold release
        assert set(await scheduled(ingest)) <= SCHEDULED_BEFORE_THE_CANCEL
    assert await stack.state(d, low) == "superseded"
    assert await stack.events(low, "DocumentSuperseded") == 1
    assert await stack.points(d, high) == 2, "the successor's data is untouched"


async def test_a_refusal_of_the_engine_is_returned_and_nothing_is_written(stack: Stack) -> None:
    """No higher version is indexed: the engine answers ``hold`` and the version stays as it was."""
    d = await stack.doc()
    low = await stack.version(d, 1, "received", placed=False)
    async with local_server() as env, cancel_workers(env.client, stack):
        ingest = await start_ingest(env.client, ingest_input(d, low))
        await until_held(stack, d, low)
        done = await env.client.execute_workflow(
            CancelAndSupersede.run,
            args=[str(d.tenant), f"ingest:{low}:0", "trace-wg"],
            id=f"canceller-{low}",
            task_queue=INGEST_QUEUE,
        )
        assert done == "hold"
        with pytest.raises(WorkflowFailureError):
            await ingest.result()  # it was cancelled all the same
    assert await stack.state(d, low) == "received"
    assert await stack.events(low, "DocumentSuperseded") == 0
