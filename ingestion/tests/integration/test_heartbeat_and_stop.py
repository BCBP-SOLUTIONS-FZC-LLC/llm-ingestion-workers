"""W2.1: the background heartbeat and the stop token, on a real Temporal dev server with the real
engine on real Postgres 19 and Qdrant (IWA-3, IWA-4, LLD 5.6, 7.1).

``delete_points`` is the long step: a tender erase whose saved placement lists thousands of
generations, the last one holding real points. Each generation is one real Qdrant call, so the
step runs for seconds and its boundary is the next generation. The workflow here is the smallest
real one (it runs one activity with the policy of LLD 5.6); nothing is scripted.

Left out: a ``SIGTERM`` sent to a worker process. ``worker.run`` turns it into the same worker
shutdown that ``Worker.shutdown`` starts, and the shutdown test below starts that.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ActivityError, CancelledError, TimeoutError, TimeoutType
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.activities._beat import pumping
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.erase import EraseActivities
from llm_ingestion_workers.types import Outcome
from tests.integration.heartbeat_probe import QUEUE, OneActivity
from tests.integration.stack import Doc, Stack

pytestmark = pytest.mark.integration
GENERATIONS = 4000


@activity.defn(name="sleeper")
async def sleeper(seconds: int) -> Outcome:
    """A real activity that does nothing but run, to try the heartbeat helper on its own."""
    await asyncio.sleep(seconds)
    return Outcome(kind="ok")


@activity.defn(name="beating_sleeper")
async def beating_sleeper(seconds: int) -> Outcome:
    """The same, under ``pumping``."""
    return await pumping(lambda: sleeper(seconds), 0.4)


@pytest.fixture(scope="module")
async def temporal() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as e:
        yield e


def worker(client: Client, stack: Stack, *, grace: int = 30) -> Worker:
    acts = EraseActivities(EngineApi(stack.engine.context), heartbeat_every_s=0.3)
    return Worker(
        client,
        task_queue=QUEUE,
        workflows=[OneActivity],
        activities=[acts.delete_points, acts.delete_rows, sleeper, beating_sleeper],
        graceful_shutdown_timeout=timedelta(seconds=grace),
    )


async def long_erase(stack: Stack) -> tuple[Doc, uuid.UUID]:
    """A tender with one version indexed at the LAST generation of a placement that lists many."""
    d = await stack.doc()
    d.generation = GENERATIONS
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 3, 1)
    await stack.save_placement(d, "tender", d.tender, list(range(1, GENERATIONS + 1)))
    return d, v


async def start(client: Client, d: Doc, attempts: int = 1) -> WorkflowHandle[OneActivity, Outcome]:
    return await client.start_workflow(
        OneActivity.run,
        args=["delete_points", [str(d.tenant), str(d.tender), "tender"], attempts],
        id=f"probe-{uuid.uuid4()}",
        task_queue=QUEUE,
    )


async def pending(
    handle: WorkflowHandle[OneActivity, Outcome], client: Client
) -> dict[str, object]:
    """What the server holds for the running activity: last beat time and decoded details."""
    desc = await handle.describe()
    acts = desc.raw_description.pending_activities
    if not acts:
        return {}
    a = acts[0]
    details = await client.data_converter.decode(list(a.heartbeat_details.payloads), [dict])
    return {
        "beat": a.last_heartbeat_time.ToNanoseconds() if a.HasField("last_heartbeat_time") else 0,
        "details": details[0] if details else {},
    }


async def until(check, seconds: float = 30.0):  # type: ignore[no-untyped-def]
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        got = await check()
        if got:
            return got
        await asyncio.sleep(0.2)
    raise AssertionError("did not happen in time")


async def test_the_server_sees_beats_while_the_engine_is_busy_and_only_counts(
    stack: Stack, temporal: WorkflowEnvironment
) -> None:
    d, _ = await long_erase(stack)
    async with worker(temporal.client, stack):
        h = await start(temporal.client, d)

        async def moving() -> dict[str, object]:
            p = await pending(h, temporal.client)
            return p if p.get("details") else {}

        first = await until(moving)
        later = await until(lambda: _advanced(h, temporal.client, first))
        assert set(later["details"]) <= {"generations_done", "points"}  # type: ignore[call-overload]
        assert all(type(v) is int for v in later["details"].values())  # type: ignore[attr-defined]
        await h.cancel()
        with pytest.raises(WorkflowFailureError):
            await h.result()


async def _advanced(h, client, first):  # type: ignore[no-untyped-def]
    p = await pending(h, client)
    return p if p and p["beat"] > first["beat"] else {}


async def test_a_cancel_stops_the_delete_at_a_generation_boundary_and_a_rerun_finishes(
    stack: Stack, temporal: WorkflowEnvironment
) -> None:
    d, v = await long_erase(stack)
    async with worker(temporal.client, stack):
        h = await start(temporal.client, d)
        await until(lambda: _started(h, temporal.client))
        began = time.monotonic()
        await h.cancel()
        with pytest.raises(WorkflowFailureError) as e:
            await h.result()
        assert isinstance(e.value.cause, (CancelledError, ActivityError))
        stopped_after = time.monotonic() - began
        # WAIT_CANCELLATION_COMPLETED: the workflow closed only after the activity had returned.
        # Measured 1.6 s with a 2 s heartbeat timeout: the SDK sends a beat every 0.8 x the timeout,
        # and a cancel is heard in the answer to it. At 30 s that is 24 s; at 60 s (parse) 48 s.
        assert stopped_after < 5
        assert await stack.points(d, v) == 3, "stopped before the last generation: nothing lost"

        # the next attempt resumes from what is left (the delete is idempotent)
        again = await start(temporal.client, d)
        out = await again.result()
        assert out.kind == "ok" and out.counts["points"] == 3
        assert await stack.points(d, v) == 0


async def _started(h, client):  # type: ignore[no-untyped-def]
    p = await pending(h, client)
    return p if p.get("details") else {}


async def test_a_worker_shutdown_stops_the_step_and_another_worker_finishes_the_attempt(
    stack: Stack, temporal: WorkflowEnvironment
) -> None:
    """``SIGTERM`` ends in ``Worker.shutdown`` (``worker.run``): the token is set, the engine ends
    at its next generation with ``Interrupted``, which is a retryable failure, and the next
    attempt on another worker completes the erase."""
    d, v = await long_erase(stack)
    first = worker(temporal.client, stack)
    await first.__aenter__()
    h = await start(temporal.client, d, attempts=3)
    await until(lambda: _started(h, temporal.client))
    await first.__aexit__(None, None, None)  # graceful: the activity is told to stop
    assert await stack.points(d, v) == 3, "the first attempt stopped before the last generation"
    # a retried attempt leaves no history event; the server keeps its failure on the pending activity
    waiting = (await h.describe()).raw_description.pending_activities[0]
    assert waiting.last_failure.application_failure_info.type == "Interrupted"
    assert waiting.attempt == 2

    async with worker(temporal.client, stack):
        out = await asyncio.wait_for(h.result(), 120)
    assert out.kind == "ok" and out.counts["points"] == 3
    assert await stack.points(d, v) == 0


async def test_without_the_background_beat_a_quiet_activity_times_out_and_with_it_it_does_not(
    stack: Stack, temporal: WorkflowEnvironment
) -> None:
    """The control for IWA-3: the same sleeping activity (5 s, heartbeat timeout 2 s)."""
    async with worker(temporal.client, stack):
        quiet = await temporal.client.start_workflow(
            OneActivity.run, args=["sleeper", [5], 1], id=f"q-{uuid.uuid4()}", task_queue=QUEUE
        )
        with pytest.raises(WorkflowFailureError) as e:
            await quiet.result()
        assert isinstance(e.value.cause, ActivityError)
        assert isinstance(e.value.cause.cause, TimeoutError)
        assert e.value.cause.cause.type == TimeoutType.HEARTBEAT

        beating = await temporal.client.start_workflow(
            OneActivity.run,
            args=["beating_sleeper", [5], 1],
            id=f"b-{uuid.uuid4()}",
            task_queue=QUEUE,
        )
        assert (await beating.result()).kind == "ok"
