"""W5.4: the cancel loop of LLD 8.5, on the Go dev server with a scripted ``await_closed`` (LI-15).

No real server can be made to miss an acknowledgement on demand, so ``await_closed`` is scripted
here (it returns the result shapes of LLD 4.4 and encodes nothing else); the cancel command, the
target workflows and the timers are real. These tests prove the workflow's loop, not the
acknowledgement, and none counts as slice evidence. The back-off base is cut to 1 s so the waits
are seconds. Real twins: ``test_await_closed_real_server.py`` (the real ``await_closed``) and
``test_cancel_real_engine.py`` (a real cancel and a real supersession).
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.worker import Worker

from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE
from llm_ingestion_workers.types import Outcome
from llm_ingestion_workers.workflows import steps
from tests.integration.support_ingest import local_server
from tests.workflow.cancel_probe import CLOSED, OPEN, CancelAndSupersede, Sleeper, scripted
from tests.workflow.support import Script

pytestmark = pytest.mark.integration
TENANT = "11111111-1111-1111-1111-111111111111"


@pytest.fixture(autouse=True)
def short_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    # ``workflows.steps`` is imported once and shared with the sandbox, so its name is the one to cut.
    monkeypatch.setattr(steps, "HOLD_BACKOFF_BASE_SECONDS", 1)


async def start_canceller(client: Client, workflow_id: str, id_: str) -> WorkflowHandle:
    return await client.start_workflow(
        CancelAndSupersede.run,
        args=[TENANT, workflow_id, "t"],
        id=id_,
        task_queue=INGEST_QUEUE,
    )


def names_of(script: Script) -> list[str]:
    return script.names()


def workers(client: Client, script: Script) -> tuple[Worker, Worker]:
    return (
        Worker(client, task_queue=INGEST_QUEUE, workflows=[Sleeper, CancelAndSupersede]),
        Worker(
            client,
            task_queue=INGEST_CONTROL_QUEUE,
            activities=scripted(script, "await_closed", "supersede_after_cancel"),
        ),
    )


async def target(client: Client) -> str:
    w = f"ingest:{uuid.uuid4()}:0"
    await client.start_workflow(Sleeper.run, 10**7, id=w, task_queue=INGEST_QUEUE)
    return w


async def test_a_cancel_racing_its_acknowledgement_is_sent_again_and_nothing_is_superseded_early() -> (
    None
):
    """``await_closed`` is scripted to miss the acknowledgement twice (the 60 s runs out)."""
    async with local_server() as env:
        script = Script(await_closed=[OPEN, OPEN, CLOSED])
        a, b = workers(env.client, script)
        async with a, b:
            h = await start_canceller(env.client, await target(env.client), "racer")
            assert await asyncio.wait_for(h.result(), 60) == "ok"
            events = (await h.fetch_history()).events
    assert names_of(script) == ["await_closed"] * 3 + ["supersede_after_cancel"]
    sent = [
        e for e in events
        if e.event_type == EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED
    ]  # fmt: skip
    assert len(sent) == 3, "the cancel goes out again after each timeout (LLD 8.5)"
    timers = [e for e in events if e.event_type == EventType.EVENT_TYPE_TIMER_STARTED]
    assert len(timers) == 2, "a jittered wait after each of the two timeouts"


async def test_a_cancel_to_a_workflow_that_does_not_exist_is_a_success_to_send() -> None:
    """IWC-8: ``not found`` on the cancel is not an error; the check says closed."""
    async with local_server() as env:
        script = Script(await_closed=[CLOSED])
        a, b = workers(env.client, script)
        async with a, b:
            h = await start_canceller(env.client, f"ingest:{uuid.uuid4()}:0", "missing")
            assert await asyncio.wait_for(h.result(), 60) == "ok"
    assert names_of(script) == ["await_closed", "supersede_after_cancel"]


@pytest.mark.parametrize(
    "bad_answer",
    [
        ApplicationError("x", type="Unclassified"),  # the lookup failed (IWC-8)
        Outcome(kind="ok"),  # ok without the closed code is not closed
        Outcome(kind="hold", code="rg_unavailable"),  # nor is any other kind
        Outcome(kind="gone", code="version"),
    ],
    ids=["lookup_failed", "ok_without_code", "hold", "gone"],
)
async def test_an_answer_that_is_not_closed_never_lets_the_supersession_run(
    bad_answer: Outcome | ApplicationError,
) -> None:
    async with local_server() as env:
        script = Script(await_closed=[bad_answer, bad_answer, CLOSED])
        a, b = workers(env.client, script)
        async with a, b:
            h = await start_canceller(env.client, await target(env.client), "bad")
            assert await asyncio.wait_for(h.result(), 60) == "ok"
    assert names_of(script) == ["await_closed"] * 3 + ["supersede_after_cancel"]


async def test_a_canceller_that_is_cancelled_itself_supersedes_nothing() -> None:
    """IWC-9: ``await_closed`` never says closed, so the canceller is still waiting."""
    async with local_server() as env:
        script = Script(await_closed=[OPEN])
        a, b = workers(env.client, script)
        async with a, b:
            h = await start_canceller(env.client, await target(env.client), "cx")
            while names_of(script).count("await_closed") < 2:
                await asyncio.sleep(0.1)
            await h.cancel()
            with pytest.raises(WorkflowFailureError) as e:
                await asyncio.wait_for(h.result(), 60)
            assert isinstance(e.value.cause, CancelledError)
    assert "supersede_after_cancel" not in names_of(script)


async def test_a_refusal_of_the_supersession_is_returned_not_lost() -> None:
    """``hold`` from ``supersede_after_cancel`` (no higher indexed version yet) reaches the caller.

    Real twin for the engine's own refusals: ``test_cancel_real_engine.py``.
    """
    async with local_server() as env:
        script = Script(
            await_closed=[CLOSED], supersede_after_cancel=[Outcome(kind="hold", code="admission")]
        )
        a, b = workers(env.client, script)
        async with a, b:
            h = await start_canceller(env.client, await target(env.client), "h")
            assert await asyncio.wait_for(h.result(), 60) == "hold"
