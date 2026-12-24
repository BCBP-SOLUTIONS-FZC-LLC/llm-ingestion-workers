"""W5.4: ``cancel_and_await`` and the supersession that follows it (LLD 8.5, IWC-1 to IWC-9).

Time-skipping server. Which parts are real and which are scripted (LI-15, LLD 17.1a):

* ``test_a_real_cancel_...``: a real sleeping workflow is cancelled with the real ``await_closed``
  on the real client; only ``supersede_after_cancel`` is scripted, so the order is what is proven.
The loop that sends the cancel again (a race, failed lookups, a cancelled canceller) is in
``tests/integration/test_cancel_loop.py``: Temporal's time-skipping server never answers a second
cancel to a workflow that already has one, or a cancel to a closed or missing one, so those run on
the dev server. Real-engine twin: ``tests/integration/test_cancel_real_engine.py``.
``embed_store`` does not exist in the engine, so the ``cancel_ids`` it returns cannot be tested;
the canceller here is a workflow of the test's own.
"""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError
from temporalio.worker import Worker

from llm_ingestion_workers.activities.cancel import CancelActivities
from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE
from llm_ingestion_workers.workflows.cancel import version_of

from .cancel_probe import CancelAndSupersede, Sleeper, scripted
from .support import Script, time_skipping

TENANT = "11111111-1111-1111-1111-111111111111"


def wid() -> tuple[str, str]:
    version = str(uuid.uuid4())
    return f"ingest:{version}:0", version


async def start_canceller(client: Client, workflow_id: str, id_: str) -> WorkflowHandle:
    return await client.start_workflow(
        CancelAndSupersede.run,
        args=[TENANT, workflow_id, "t"],
        id=id_,
        task_queue=INGEST_QUEUE,
        execution_timeout=timedelta(days=365),
    )


async def run_canceller(client: Client, workflow_id: str, id_: str) -> str:
    return str(await (await start_canceller(client, workflow_id, id_)).result())


async def target(client: Client) -> str:
    """A real running workflow to cancel: the test server never answers a cancel to a missing one."""
    w, _ = wid()
    await client.start_workflow(Sleeper.run, 10**7, id=w, task_queue=INGEST_QUEUE)
    return w


def names_of(script: Script) -> list[str]:
    return script.names()


def test_the_version_is_read_from_an_ingest_id_and_from_nothing_else() -> None:
    w, version = wid()
    assert version_of(w) == version
    for bad in (f"promotion:{uuid.uuid4()}", f"erase:tender:{uuid.uuid4()}", "ingest:x:0", ""):
        with pytest.raises(ValueError):
            version_of(bad)


async def test_a_real_cancel_is_awaited_and_only_then_the_version_is_superseded() -> None:
    w, version = wid()
    async with time_skipping() as env:
        script = Script()
        client = env.client
        async with (
            Worker(client, task_queue=INGEST_QUEUE, workflows=[Sleeper, CancelAndSupersede]),
            Worker(
                client,
                task_queue=INGEST_CONTROL_QUEUE,
                activities=[
                    CancelActivities(client, poll_s=0.1).await_closed,
                    *scripted(script, "supersede_after_cancel"),
                ],
            ),
        ):
            target = await client.start_workflow(Sleeper.run, 10**7, id=w, task_queue=INGEST_QUEUE)
            out = await client.execute_workflow(
                CancelAndSupersede.run,
                args=[TENANT, w, "trace"],
                id="canceller",
                task_queue=INGEST_QUEUE,
            )
            with pytest.raises(WorkflowFailureError) as e:
                await target.result()
            assert isinstance(e.value.cause, CancelledError), "IWC-4: Cancelled, not failed"
    assert out == "ok"
    assert [(n, a[1]) for n, a in script.calls] == [("supersede_after_cancel", version)]
