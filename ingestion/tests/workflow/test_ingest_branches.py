"""W1.7, W1.6: every branch of ``IngestVersionWorkflow`` reached so far (LLD 6.1, 8.1).

Scripted activity results, under LI-15 and LLD 17.1a: the time-skipping server stands in for waits
no real run gives on demand. These tests prove the workflow's branching and timers, not the
engine. Real-engine twin: ``tests/integration/test_ingest_real_engine.py``.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest
from temporalio.client import Client

from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import Outcome
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow

from .support import INPUT, MINE, OK, Script, Sleep, time_skipping, workers


async def run(client: Client, script: Script) -> str:
    async with workers(client, script, [IngestVersionWorkflow]):
        return await client.execute_workflow(
            IngestVersionWorkflow.run,
            INPUT,
            id=f"ingest:{uuid.uuid4()}:0",
            task_queue=INGEST_QUEUE,
            execution_timeout=timedelta(days=365),
        )


async def test_gone_ends_quietly_before_anything_else() -> None:
    async with time_skipping() as env:
        s = Script(version_state=[Outcome(kind="gone", code="version")])
        assert await run(env.client, s) == names.END_GONE
    assert s.names() == ["version_state"]


@pytest.mark.parametrize("state", ["indexed", "quarantined", "purged", "superseded", ""])
async def test_a_version_that_is_not_received_or_parsing_is_not_mine(state: str) -> None:
    async with time_skipping() as env:
        s = Script(version_state=[Outcome(kind="ok", code=state)])
        assert await run(env.client, s) == names.END_NOT_MINE
    assert s.names() == ["version_state"]


async def test_resolved_after_admit_and_resolve() -> None:
    async with time_skipping() as env:
        s = Script(version_state=[MINE])
        assert await run(env.client, s) == names.END_RESOLVED
    assert s.names() == ["version_state", "admit_version", "resolve_collection"]


async def test_admission_waits_then_resolves() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE],
            admit_version=[Outcome(kind="wait", seconds=45), Outcome(kind="wait", seconds=45), OK],
        )
        assert await run(env.client, s) == names.END_RESOLVED
    assert s.names() == [
        "version_state",
        "admit_version",
        "admit_version",
        "admit_version",
        "resolve_collection",
    ]


async def test_quarantine_by_the_engine_ends_quarantined_without_a_second_write() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE],
            resolve_collection=[
                Outcome(kind="quarantine", code="collection_purging", stage="intake")
            ],
        )
        assert await run(env.client, s) == names.END_QUARANTINED
    assert "quarantine_version" not in s.names()


async def test_a_hold_is_recorded_waited_and_released() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE],
            resolve_collection=[Outcome(kind="hold", code="rg_unavailable"), OK],
        )
        assert await run(env.client, s) == names.END_RESOLVED
    assert s.names() == [
        "version_state",
        "admit_version",
        "resolve_collection",
        "record_hold",
        "version_state",
        "resolve_collection",
        "release_hold",
    ]
    assert s.calls[3][1][2] == "rg_unavailable"


async def test_a_hold_that_outlives_the_liveness_bound_is_quarantined() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE],
            resolve_collection=[Outcome(kind="hold", code="rg_unavailable")],
        )
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("stage_failure", "intake", "hold_timeout")


async def test_an_exempt_hold_is_never_quarantined_and_ends_when_released() -> None:
    frozen = Outcome(kind="hold", code="collection_frozen")
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[*([frozen] * 120), OK])
        assert await run(env.client, s) == names.END_RESOLVED
    assert "quarantine_version" not in s.names()


async def test_a_hold_ends_quietly_when_the_row_is_gone_at_a_wake() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE, Outcome(kind="gone", code="superseded")],
            resolve_collection=[Outcome(kind="hold", code="rg_unavailable")],
        )
        assert await run(env.client, s) == names.END_GONE
    assert "release_hold" not in s.names()


async def test_a_step_that_errors_on_every_attempt_is_held_not_quarantined() -> None:
    """IWH-2: exhausted attempts on an error become ``retries_exhausted``, then release at once."""
    from temporalio.exceptions import ApplicationError

    boom = ApplicationError("x", type="Transient")
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[boom, boom, boom, OK])
        assert await run(env.client, s) == names.END_RESOLVED
    held = [a for n, a in s.calls if n == "record_hold"]
    assert held[0][2] == "retries_exhausted"
    assert "quarantine_version" not in s.names()


async def test_past_the_active_bound_the_version_is_quarantined(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """IWH-6, a clock edge (LI-15): the bound is set to -1 s so that the first check passes it.

    The sandbox reads ``tuning`` when it loads the workflow, so the patch is in force for the run.
    """
    from llm_ingestion_workers import tuning

    monkeypatch.setattr(tuning, "WORKFLOW_ACTIVE_BOUND_SECONDS", -1)
    async with time_skipping() as env:
        s = Script(version_state=[MINE])
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("stage_failure", "intake", "stage_timeout")


async def test_a_cancelled_workflow_writes_nothing_on_the_way_out() -> None:
    """IWC-2: a cancel in a hold wait ends it Cancelled; no quarantine, no hold release."""
    from temporalio.client import WorkflowFailureError
    from temporalio.exceptions import CancelledError

    frozen = Outcome(kind="hold", code="collection_frozen")
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[frozen])
        async with workers(env.client, s, [IngestVersionWorkflow]):
            h = await env.client.start_workflow(
                IngestVersionWorkflow.run, INPUT, id="ingest:cancel:0", task_queue=INGEST_QUEUE
            )
            while "record_hold" not in s.names():
                await asyncio.sleep(0.05)
            await h.cancel()
            with pytest.raises(WorkflowFailureError) as e:
                await h.result()
            assert isinstance(e.value.cause, CancelledError)
    assert "quarantine_version" not in s.names() and "release_hold" not in s.names()


async def test_a_step_that_fails_in_an_unknown_way_is_held_as_unclassified() -> None:
    """IWH-2 and LLD 4.4: three ``Unclassified`` failures end as the hold ``unclassified``.

    Scripted (LI-15). Real-engine twin: none; the real wrapper's unclassified path is
    ``tests/integration/test_engine_wrappers.py`` and the hold it records is the real engine's.
    """
    from temporalio.exceptions import ApplicationError

    bad = ApplicationError("x", type="Unclassified")
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[bad, bad, bad, OK])
        assert await run(env.client, s) == names.END_RESOLVED
    assert [a[2] for n, a in s.calls if n == "record_hold"] == ["unclassified"]


async def test_a_step_that_times_out_on_every_attempt_is_quarantined_not_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """IWH-5. Scripted (LI-15): the 60 s timeout of ``resolve_collection`` is cut to 1 s.

    The sandbox reads ``tuning`` when it loads the workflow, and the table is shared, so the patch
    is in force for the run. The activity really runs past its timeout three times (real seconds).
    Real-engine twin: none can exist; no real engine call is made to run past a timeout on demand.
    """
    from llm_ingestion_workers import tuning

    monkeypatch.setitem(
        tuning.ACTIVITY_POLICIES, "resolve_collection", tuning.ActivityPolicy(1, None, 3, 2, True)
    )
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[Sleep()])
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("stage_failure", "intake", "stage_timeout")
    assert "record_hold" not in s.names()
