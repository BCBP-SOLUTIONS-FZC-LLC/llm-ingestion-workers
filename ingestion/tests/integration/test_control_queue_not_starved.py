"""W5.8: with every work slot busy, control activities still finish in seconds (LLD 5.3, 17.6).

All of it is real. The worker is the real process, started as the image starts it
(``worker.main``: observability, the client, the engine, ``activities.build.registrations``, the
work worker and the control worker, the ops server), with the erase role and its work slots set
to two through the real setting ``MAX_CONCURRENT_ACTIVITIES``. Both slots are held by real
``delete_points`` activities, each erasing the 6,000 generations of a tender on the real Qdrant and
the real Postgres, as ``test_canary_scan.py`` does. The control activities are the real wrappers
on the real engine. The dev server is Temporal's real one.

Why the erase role and not ingest: the ingest role's one slot (ING WK-5) can only be held by a
real ingest step, and the engine has none that lasts (``resolve_collection`` fails fast against a
closed R&G port; ``parse`` and the rest do not exist). The mechanism under test, the two queues
and their separate slots, is the same for both roles (``worker.run``).

The negative control: a short real work activity (``verify``) sent to the same busy work queue
is not picked up (schedule-to-start timeout), and is served at once when the slots are free.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator

import pytest
from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from tests.integration.slot_probe import PROBE_QUEUE, ControlCalls, SlotHolder, WorkQueueCall
from tests.integration.stack import BOUNCER, QDRANT, Doc, Stack, _dsn
from tests.support_wb import free_port

pytestmark = pytest.mark.integration
GENERATIONS = 6000  # tens of seconds of real Qdrant calls: far longer than this test needs
SLOTS = 2
SECONDS_BOUND = 5.0  # "seconds": the LLD gives no figure; a control call is milliseconds here


@pytest.fixture(scope="module")
async def server() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as env:
        yield env


def start_process(
    address: str, database_url: str, ops: int, metrics: int
) -> subprocess.Popen[bytes]:
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": os.environ.get("HOME", ""),
        "APP_ENV": "test",
        "WORKER_ROLE": "erase",
        "MAX_CONCURRENT_ACTIVITIES": str(SLOTS),
        "TEMPORAL_ADDRESS": address,
        "BUILD_ID": "slots-test",
        "WORKER_SHUTDOWN_GRACE_SECONDS": "90",
        "DATABASE_URL": database_url,
        "QDRANT_URL": QDRANT,
        "RG_BASE_URL": "http://127.0.0.1:1",  # a closed port: R&G is the owner's, never called
    }
    code = f"from llm_ingestion_workers.worker import main; main(ops_port={ops}, metrics_address='127.0.0.1:{metrics}')"
    return subprocess.Popen([sys.executable, "-c", code], env=env)  # noqa: S603


async def wait_ready(proc: subprocess.Popen[bytes], ops: int) -> None:
    import httpx

    async with httpx.AsyncClient() as c:
        for _ in range(300):
            assert proc.poll() is None, f"the worker exited with {proc.returncode}"
            try:
                if (await c.get(f"http://127.0.0.1:{ops}/ready")).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError("the worker never became ready")


async def seeded_tender(stack: Stack) -> tuple[Doc, uuid.UUID]:
    """A tender with real rows and points in its first generations and a saved placement."""
    d = await stack.doc()
    d.generation = GENERATIONS
    v = await stack.version(d, 1)
    await stack.write_partial(d, v, 2, 1)
    await stack.save_placement(d, "tender", d.tender, list(range(1, GENERATIONS + 1)))
    return d, v


async def running_deletes(handle: WorkflowHandle) -> int:
    """How many ``delete_points`` attempts the server shows as started for this workflow."""
    d = await handle.describe()
    return sum(
        1
        for a in d.raw_description.pending_activities
        if a.activity_type.name == "delete_points"
        and a.state == PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
    )


async def test_control_activities_finish_while_every_work_slot_is_busy(
    stack: Stack, server: WorkflowEnvironment
) -> None:
    client: Client = server.client
    ops, metrics = free_port(), free_port()
    holders = [await seeded_tender(stack) for _ in range(SLOTS)]
    c, c_version = await stack.doc(), None
    c_version = await stack.version(c, 1)
    url = _dsn(stack.db_name, "ing_activity_login").replace(":25435/", f":{BOUNCER}/")
    proc = start_process(client.service_client.config.target_host, url, ops, metrics)
    try:
        await wait_ready(proc, ops)
        async with Worker(
            client, task_queue=PROBE_QUEUE, workflows=[SlotHolder, ControlCalls, WorkQueueCall]
        ):
            started = [
                await client.start_workflow(
                    SlotHolder.run,
                    args=[str(d.tenant), str(d.tender)],
                    id=f"slot-holder-{d.tender}",
                    task_queue=PROBE_QUEUE,
                )
                for d, _ in holders
            ]
            # every slot is busy: the server shows both deletes started, none finished
            for _ in range(100):
                busy = [await running_deletes(h) for h in started]
                if busy == [1] * SLOTS:
                    break
                await asyncio.sleep(0.1)
            assert busy == [1] * SLOTS, "both work slots must be held by a running delete_points"

            t0 = time.monotonic()
            done = await client.execute_workflow(
                ControlCalls.run,
                args=[str(c.tenant), str(c_version), str(c.tender)],
                id="control-calls",
                task_queue=PROBE_QUEUE,
            )
            took = time.monotonic() - t0
            assert done == ["version_state", "record_hold", "release_hold", "list_open_work"]
            assert took < SECONDS_BOUND, took
            assert [await running_deletes(h) for h in started] == [1] * SLOTS, "still busy after"

            # negative control: the same queue family, the work side, is not served
            first = await client.execute_workflow(
                WorkQueueCall.run,
                args=[str(holders[0][0].tenant), str(holders[0][0].tender)],
                id="work-call-busy",
                task_queue=PROBE_QUEUE,
            )
            assert first == "starved"
            assert [await running_deletes(h) for h in started] == [1] * SLOTS

            for h in started:  # stop the real deletes at a generation boundary
                await h.cancel()
            for h in started:
                with pytest.raises(WorkflowFailureError) as e:
                    await asyncio.wait_for(h.result(), 90)
                assert isinstance(e.value.cause, CancelledError)
            second = await client.execute_workflow(
                WorkQueueCall.run,
                args=[str(holders[0][0].tenant), str(holders[0][0].tender)],
                id="work-call-free",
                task_queue=PROBE_QUEUE,
            )
            # picked up within the 5 s schedule-to-start limit (the verify itself scans 6,000
            # generations and runs longer; that is not what is measured)
            assert second == "served", "the same call is served once a slot is free"
    finally:
        proc.send_signal(signal.SIGTERM)
        code = proc.wait(timeout=120)
    assert code == 0
