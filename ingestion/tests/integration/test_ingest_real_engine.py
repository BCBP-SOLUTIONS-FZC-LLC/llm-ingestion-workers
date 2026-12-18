"""W1.7 on the real thing: ``IngestVersionWorkflow`` with the real wrappers on the real engine.

Real Postgres 19 with row security, real Qdrant, a real Temporal server, the engine built by
``bootstrap.build``. R&G is a closed port: a step that needs R&G's answer is not run here (see the
list in the report). Nothing is scripted. With ``RECORD_HISTORIES=1`` each run's history is
written for the replay suite (``make record-histories``).
"""

from __future__ import annotations

import asyncio
import uuid

import pytest

from llm_ingestion_workers.workflows import names
from tests.integration.stack import Doc, Stack
from tests.integration.support_ingest import (
    ingest_input,
    local_server,
    real_workers,
    record,
    skipping_server,
    start_ingest,
)

pytestmark = pytest.mark.integration
QUARANTINE_PARSE = ("stage_failure", "parse", "stage_timeout", "")


async def quarantine_row(stack: Stack, d: Doc, v: uuid.UUID) -> tuple[str, str, str | None]:
    async with stack.tenant_conn(d.tenant) as c:
        r = await c.fetchrow(
            "SELECT reason::text, stage_failed, cause FROM ingestion.quarantine "
            "WHERE document_version_id = $1",
            v,
        )
    assert r is not None
    return r["reason"], r["stage_failed"], r["cause"]


async def test_a_version_that_is_gone_ends_quietly(stack: Stack) -> None:
    d = await stack.doc()
    async with local_server() as env, real_workers(env.client, stack):
        h = await start_ingest(env.client, ingest_input(d, uuid.uuid4()))
        assert await h.result() == names.END_GONE
        await record(h, "ingest_gone")


async def test_a_version_that_is_not_received_or_parsing_is_not_mine(stack: Stack) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1, state="quarantined")
    async with local_server() as env, real_workers(env.client, stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await h.result() == names.END_NOT_MINE
        await record(h, "ingest_not_mine")
    assert await stack.state(d, v) == "quarantined"


async def test_an_object_key_outside_the_tenant_is_quarantined_before_any_call_to_r_and_g(
    stack: Stack,
) -> None:
    """Admit, then resolve: the engine's intake check 1 quarantines and writes S-03 itself."""
    d = await stack.doc()
    v = await stack.version(
        d, 1, state="received", placed=False, object_key=f"tenants/{uuid.uuid4()}/o"
    )
    async with local_server() as env, real_workers(env.client, stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await h.result() == names.END_QUARANTINED
        await record(h, "ingest_quarantined_intake")
    assert await stack.state(d, v) == "quarantined"
    assert await stack.events(v, "DocumentQuarantined") == 1
    assert await quarantine_row(stack, d, v) == (
        "input_contract_violation",
        "intake",
        "tenant_mismatch",
    )


async def test_a_held_version_is_recorded_waited_and_quarantined_at_the_liveness_bound(
    stack: Stack,
) -> None:
    """R&G is a closed port, so the engine's real answer is the hold ``rg_unavailable``.

    Real activities on the time-skipping server: the wait is Temporal's timer, the hold is the
    engine's. The version is quarantined ``stage_failure`` / ``hold_timeout`` after 24 hours.
    """
    d = await stack.doc()
    v = await stack.version(d, 1, state="received", placed=False)
    async with skipping_server() as env, real_workers(env.client, stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await asyncio.wait_for(h.result(), 300) == names.END_QUARANTINED
        await record(h, "ingest_hold_liveness_quarantine")
    assert await stack.state(d, v) == "quarantined"
    assert await quarantine_row(stack, d, v) == ("stage_failure", "intake", "hold_timeout")


async def test_admission_waits_while_the_tenant_is_full_then_goes_on(stack: Stack) -> None:
    """Three versions of the tenant are parsing (the cap), so the fourth is told to wait.

    The engine records the admission hold and answers ``wait`` (30 s); one running version is
    quarantined by the real engine, the fourth is admitted at its next ask and then fails the
    intake check 1 of ``resolve_collection``: admit, resolve, quarantine, all real.
    """
    from llm_ingestion_workers.activities.control import ControlActivities
    from llm_ingestion_workers.activities.engine_api import EngineApi

    d = await stack.doc()
    running = [await stack.version(d, n) for n in (1, 2, 3)]
    v = await stack.version(
        d, 4, state="received", placed=False, object_key=f"tenants/{uuid.uuid4()}/o"
    )
    acts = ControlActivities(EngineApi(stack.engine.context))
    async with local_server() as env, real_workers(env.client, stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        for _ in range(100):  # until the engine has recorded the admission hold
            await asyncio.sleep(0.1)
            if (await acts.version_state(str(d.tenant), str(v))).stage == "admission":
                break
        else:
            pytest.fail("no admission hold was recorded")
        assert not (await h.describe()).close_time
        q = await acts.quarantine_version(str(d.tenant), str(running[0]), *QUARANTINE_PARSE)
        assert q.kind == "quarantine"
        assert await asyncio.wait_for(h.result(), 120) == names.END_QUARANTINED
        await record(h, "ingest_admission_wait")
        asked = [
            e.activity_task_scheduled_event_attributes.activity_type.name
            for e in (await h.fetch_history()).events
            if e.HasField("activity_task_scheduled_event_attributes")
        ]
        assert asked.count("admit_version") == 2
    assert await stack.state(d, v) == "quarantined"
