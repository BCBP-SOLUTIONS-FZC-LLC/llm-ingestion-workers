"""W6.1 on the real thing: ``EraseScopeWorkflow`` on a real Temporal dev server, the real engine on
real Postgres 19 (row security), real Qdrant, real Valkey and floci for S3 (Built only, never
Proven; build tracker 4b). Nothing is scripted.

R&G is a closed port (``stack.py``), so these runs never reach the owner's service. That fixes
what can be proven here: a version or a tender with no placement has no collection for
``read_placement`` to ask R&G about, so the whole run to ``erased`` is real, and a version with
points and R&G down really holds on ``read_placement``. An erase of a version with points through
to zero needs R&G's real answer (C-I2); that run is not here (see ``test_erase_wrappers.py`` for
the same steps one by one on the real engine). Scripted twin: ``tests/workflow/test_erase.py``.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.workflows import names
from tests.integration.stack import (
    RG_URL,
    SOURCE_BUCKET,
    Doc,
    Stack,
    need_floci,
    open_stack,
)
from tests.integration.support_cancel import cancel_workers
from tests.integration.support_erase import (
    activity_names,
    erase_input,
    erase_workers,
    start_erase,
)
from tests.integration.support_ingest import ingest_input, local_server, record, start_ingest

pytestmark = pytest.mark.integration


async def until_held(stack: Stack, d: Doc, v: uuid.UUID) -> None:
    acts = ControlActivities(EngineApi(stack.engine.context))
    for _ in range(150):
        await asyncio.sleep(0.1)
        if (await acts.version_state(str(d.tenant), str(v))).stage == "rg_unavailable":
            return
    pytest.fail("the version never held on rg_unavailable")


async def until_waiting(handle: WorkflowHandle) -> None:
    """A timer in the erase's history: an activity answered hold and the workflow went to sleep."""
    for _ in range(150):
        await asyncio.sleep(0.1)
        events = (await handle.fetch_history()).events
        if any(e.event_type == EventType.EVENT_TYPE_TIMER_STARTED for e in events):
            return
    pytest.fail("the erase never went to a hold wait")


async def quarantine_rows(stack: Stack, d: Doc) -> int:
    async with stack.tenant_conn(d.tenant) as c:
        return int(await c.fetchval("SELECT count(*) FROM ingestion.quarantine"))


async def seed_intermediates(stack: Stack, d: Doc, v: uuid.UUID) -> None:
    """What an ingest leaves besides rows and points: objects in the working bucket and cache keys."""
    await stack.put_object(f"{d.tenant}/ingestion/{v}/ir.json")
    await stack.put_object(f"{d.tenant}/ingestion/{v}/chunks.json")
    await stack.put_cache(d.tenant, "ir", f"{v}:p1")
    await stack.put_cache(d.tenant, "profile", "unrelated")  # not this scope's: must stay


async def test_a_purge_during_a_held_ingest_cancels_it_and_ends_erased_with_two_verifies(
    stack: Stack,
) -> None:
    need_floci()
    d = await stack.doc()
    v = await stack.version(d, 1, "received", placed=False)
    await seed_intermediates(stack, d, v)
    # Tender's source object: never ours to delete (LLD 8.2)
    assert stack.s3 is not None
    await stack.s3.put(SOURCE_BUCKET, f"tenants/{d.tenant}/obj-{v}", b"source")
    async with (
        local_server() as env,
        cancel_workers(env.client, stack),
        erase_workers(env.client, stack),
    ):
        ingest = await start_ingest(env.client, ingest_input(d, v))
        await until_held(stack, d, v)

        erase = await start_erase(env.client, erase_input(d, "document_version", v))
        assert await erase.result() == names.END_ERASED
        with pytest.raises(WorkflowFailureError) as e:
            await ingest.result()
        assert isinstance(e.value.cause, CancelledError), "IWC-4: Cancelled, not failed"
        await record(erase, "erase_document_cancels_ingest_patched")
        ran = await activity_names(erase)

    assert ran[:2] == ["erase_should_proceed", "list_open_work"]
    assert "await_closed" in ran[: ran.index("fence_and_hide")], "IWC-6: closed before the fence"
    assert ran[ran.index("fence_and_hide") :] == [
        "fence_and_hide", "read_placement", "delete_points", "delete_rows", "delete_objects",
        "delete_caches", "verify", "list_open_work", "verify", "ledger_and_publish",
    ]  # fmt: skip
    assert await stack.objects(f"{d.tenant}/ingestion/{v}/") == 0
    assert await stack.caches(d.tenant) == 1, "only the unrelated key is left"
    assert await stack.s3.list_versions(SOURCE_BUCKET, f"tenants/{d.tenant}/obj-{v}"), (
        "Tender's source object is untouched"
    )
    assert await stack.state(d, v) == "purged"
    assert (await stack.ledger(d.tenant, "document_version", v))["status"] == "completed"
    assert await quarantine_rows(stack, d) == 0


async def test_a_tender_erase_with_nothing_placed_deletes_its_objects_and_caches(
    stack: Stack,
) -> None:
    need_floci()
    d = await stack.doc()
    v = await stack.version(d, 1, "quarantined", placed=False)  # a row of the tender, no collection
    await seed_intermediates(stack, d, v)
    await stack.put_cache(d.tenant, "tender", f"{d.tender}")
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "tender", d.tender))
        assert await erase.result() == names.END_ERASED
        await record(erase, "erase_tender_objects_caches_patched")
        ran = await activity_names(erase)
    assert "fence_and_hide" not in ran and ran.count("verify") == 2
    assert ran.count("delete_objects") == 1 and ran.count("delete_caches") == 1
    assert await stack.objects(f"{d.tenant}/ingestion/{v}/") == 0
    assert await stack.caches(d.tenant) == 1
    assert (await stack.ledger(d.tenant, "tender", d.tender))["status"] == "completed"


async def test_with_r_and_g_down_the_erase_holds_deletes_nothing_and_never_quarantines(
    stack: Stack,
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 3, 1)
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "document_version", v))
        await until_waiting(erase)
        assert await activity_names(erase) == [
            "erase_should_proceed", "list_open_work", "fence_and_hide", "read_placement",
        ]  # fmt: skip
        await erase.cancel()
        with pytest.raises(WorkflowFailureError) as e:
            await erase.result()
        assert isinstance(e.value.cause, CancelledError)
        await record(erase, "erase_cancelled_in_hold_patched")
    # the fence ran (hidden, purged) but without a placement nothing could be deleted
    assert await stack.state(d, v) == "purged"
    assert await stack.points(d, v) == 3 and await stack.rows(d, v) == 3
    assert await quarantine_rows(stack, d) == 0, "an erase never quarantines"
    c = await stack.connect()
    try:
        assert (
            await c.fetchval("SELECT count(*) FROM ingestion.erasure_ledger WHERE target_id=$1", v)
            == 0
        ), "no placement was read, so nothing was recorded and nothing was closed"
    finally:
        await c.close()


@pytest_asyncio.fixture(loop_scope="session")
async def rg_stack() -> AsyncIterator[Stack]:
    """The real engine pointed at R&G's real service (RG_BASE_URL, default :28080)."""
    st = await open_stack(RG_URL)
    try:
        yield st
    finally:
        await st.close()


@pytest.mark.needs_rg
async def test_a_seeded_version_is_erased_to_zero_through_the_workflow_with_two_verifies(
    rg_stack: Stack,
) -> None:
    """NEEDS R&G's service (:28080), which is the owner's: written, not run by the build agent.

    A version with 3 points and 3 rows, its placement saved in the ledger as ``read_placement``
    leaves it. The workflow's own ``read_placement`` asks R&G's C-I2 for the collection; this
    collection is the test's own, so the run assumes R&G answers ``404`` for an id it does not
    know, which the engine reads as "gone, keep the saved placement" (Ingestion Service LLD 8.3).
    **Not verified against R&G's contract**: if R&G answers anything else, the run holds on
    ``read_placement`` and this test fails there, not at the zero.
    """
    d = await rg_stack.doc()
    v = await rg_stack.version(d, 1)
    await rg_stack.make_indexed(d, v, 3, 1)
    await rg_stack.save_placement(d, "document_version", v)
    assert (await rg_stack.points(d, v), await rg_stack.rows(d, v)) == (3, 3)
    async with local_server() as env, erase_workers(env.client, rg_stack):
        erase = await start_erase(env.client, erase_input(d, "document_version", v))
        assert await erase.result() == names.END_ERASED
        ran = await activity_names(erase)
    assert ran.count("verify") == 2 and ran.count("delete_points") == 1
    assert (await rg_stack.points(d, v), await rg_stack.rows(d, v)) == (0, 0)
    assert await rg_stack.state(d, v) == "purged"
    assert (await rg_stack.ledger(d.tenant, "document_version", v))["status"] == "completed"
    assert await rg_stack.events(v, "DocumentPurged") == 1
