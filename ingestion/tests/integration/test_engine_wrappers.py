"""W1.5: each activity wrapper against the real engine on real Postgres 19 (row security, as the
worker role through PgBouncer) and real Qdrant.

The engine is built by the real ``bootstrap.build``. R&G's address is a closed port, so no test
here can reach R&G's service; the ones that need it are marked ``needs_rg`` and are left to the
owner. Nothing in this file is scripted: every outcome comes from the engine's own answer.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.types import OpenWorkIds, Outcome
from tests.integration.stack import RG_URL, Stack, act, open_stack

pytestmark = pytest.mark.integration


@pytest.fixture
def acts(stack: Stack) -> ControlActivities:
    return ControlActivities(EngineApi(stack.engine.context))


def s(*ids: uuid.UUID) -> list[str]:
    return [str(i) for i in ids]


async def test_version_state_returns_codes_and_counts(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    out = await acts.version_state(*s(d.tenant, v))
    assert out == Outcome(
        kind="ok",
        code="parsing",
        counts={"role_version": 1, "has_collection": 1, "tombstoned": 0},
    )
    assert await acts.version_state(*s(d.tenant, uuid.uuid4())) == Outcome(
        kind="gone", code="version"
    )


async def test_another_tenant_sees_no_version(stack: Stack, acts: ControlActivities) -> None:
    """Row security through the wrapper: a version is `gone` for a tenant that does not own it."""
    d = await stack.doc()
    v = await stack.version(d, 1)
    assert (await acts.version_state(*s(uuid.uuid4(), v))).kind == "gone"


async def test_admit_version(stack: Stack, acts: ControlActivities) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    assert await acts.admit_version(*s(d.tenant, v)) == Outcome(kind="ok")
    assert (await acts.admit_version(*s(d.tenant, uuid.uuid4()))).kind == "gone"


async def test_record_and_release_hold(stack: Stack, acts: ControlActivities) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    a = await acts.record_hold(*s(d.tenant, v), "collection_frozen")
    assert a == Outcome(kind="ok", code="collection_frozen", counts={"set": 1, "alert": 0})
    assert (await acts.version_state(*s(d.tenant, v))).stage == "collection_frozen"
    odd = await acts.record_hold(*s(d.tenant, v), "no_such_reason")
    assert (odd.code, odd.counts["alert"]) == ("unclassified", 1), "outside the closed list"
    assert (await acts.release_hold(*s(d.tenant, v))).counts == {"released": 1}
    assert (await acts.release_hold(*s(d.tenant, v))).counts == {"released": 0}
    assert (await acts.version_state(*s(d.tenant, v))).stage == ""


async def test_quarantine_removes_partial_data_and_is_idempotent(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.write_partial(d, v, 3)
    assert (await stack.points(d, v), await stack.rows(d, v)) == (3, 3)

    out = await act(
        acts.quarantine_version,
        *s(d.tenant, v),
        "embed_failure",
        "embed",
        "retry_exhausted",
        "trace",
    )
    assert out == Outcome(
        kind="quarantine",
        code="embed_failure",
        stage="embed",
        counts={"failure_count": 1, "already": 0},
    )
    assert await stack.state(d, v) == "quarantined"
    assert (await stack.points(d, v), await stack.rows(d, v)) == (0, 0)
    again = await act(
        acts.quarantine_version, *s(d.tenant, v), "embed_failure", "embed", "retry_exhausted", ""
    )
    assert again.counts == {"failure_count": 1, "already": 1}
    assert await stack.events(v, "DocumentQuarantined") == 1


async def test_a_quarantine_triple_outside_the_registry_is_stored_as_unclassified(
    stack: Stack, acts: ControlActivities
) -> None:
    """IWH-6: the engine's own ``classify`` is the check; the wrapper reports what was stored."""
    d = await stack.doc()
    v = await stack.version(d, 1)
    out = await act(
        acts.quarantine_version, *s(d.tenant, v), "parse_timeout", "embed", "workflow_timeout", ""
    )
    assert (out.kind, out.code, out.stage) == ("quarantine", "stage_failure", "embed")


async def test_quarantine_of_an_indexed_version_is_gone_and_keeps_its_points(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 2, 1)
    out = await act(
        acts.quarantine_version, *s(d.tenant, v), "embed_failure", "embed", "retry_exhausted", ""
    )
    assert out == Outcome(kind="gone", code="version")
    assert await stack.points(d, v) == 2


async def test_resolve_collection_check_1_quarantines_before_any_r_and_g_call(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1, "received", placed=False, object_key=f"tenants/{uuid.uuid4()}/o")
    out = await acts.resolve_collection(*s(d.tenant, v), "trace")
    assert out == Outcome(kind="quarantine", code="input_contract_violation", stage="intake")
    assert await stack.state(d, v) == "quarantined"
    assert await stack.events(v, "DocumentQuarantined") == 1
    again = await acts.resolve_collection(*s(d.tenant, v), "trace")
    assert again.kind == "quarantine", "a repeat answers the same and writes no second event"
    assert await stack.events(v, "DocumentQuarantined") == 1


async def test_resolve_collection_with_r_and_g_unreachable_is_a_hold(
    stack: Stack, acts: ControlActivities
) -> None:
    """The real R&G client against a closed port: the engine's own ``Hold``, not a failure."""
    d = await stack.doc()
    v = await stack.version(d, 1, "received", placed=False)
    assert await acts.resolve_collection(*s(d.tenant, v), "") == Outcome(
        kind="hold", code="rg_unavailable"
    )
    assert await stack.state(d, v) == "received"


async def test_resolve_collection_returns_a_stored_placement_without_asking_r_and_g(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1, "received")
    assert await acts.resolve_collection(*s(d.tenant, v), "") == Outcome(
        kind="ok", counts={"index_generation": 1, "stored_now": 0}
    )


async def test_supersede_after_cancel(stack: Stack, acts: ControlActivities) -> None:
    d = await stack.doc()
    low = await stack.version(d, 1)
    await stack.write_partial(d, low, 3)
    high = await stack.version(d, 2)
    await stack.make_indexed(d, high, 2, 2)

    out = await act(acts.supersede_after_cancel, *s(d.tenant, low), "")
    assert out.counts == {"points_removed": 3, "rows_removed": 3, "already": 0}
    assert await stack.state(d, low) == "superseded"
    assert await stack.points(d, high) == 2, "the successor is untouched"
    again = await act(acts.supersede_after_cancel, *s(d.tenant, low), "")
    assert again.counts == {"points_removed": 0, "rows_removed": 0, "already": 1}
    assert await stack.events(low, "DocumentSuperseded") == 1


async def test_supersede_without_a_higher_version_is_a_hold(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    alone = await stack.version(d, 1)
    assert await act(acts.supersede_after_cancel, *s(d.tenant, alone), "") == Outcome(
        kind="hold", code="unclassified"
    )


async def test_prepare_reindex(stack: Stack, acts: ControlActivities) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1, "quarantined")
    rid = uuid.uuid4()
    async with stack.tenant_conn(d.tenant) as c:
        await c.execute(
            "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id,"
            " reason, requested_by, status) VALUES ($1, $2, $3, 'manual_retry', 'tender', "
            "'pending'::ingestion.reindex_status)", rid, d.tenant, v,
        )  # fmt: skip
    out = await acts.prepare_reindex(*s(d.tenant, v, rid))
    assert out.kind == "ok" and out.counts["moved"] == 1 and out.counts["keep_ir"] == 1
    assert await stack.state(d, v) == "parsing"
    unknown = await acts.prepare_reindex(*s(d.tenant, v, uuid.uuid4()))
    assert unknown == Outcome(kind="gone", code="request")


async def test_erase_should_proceed(stack: Stack, acts: ControlActivities) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    assert await acts.erase_should_proceed(str(d.tenant), str(v), "document_version") == Outcome(
        kind="ok", code="proceed"
    )
    # A tenant whose registry row does not say `purging` is never purged: the erase ends.
    assert await acts.erase_should_proceed(str(d.tenant), str(d.tenant), "tenant") == Outcome(
        kind="gone", code="abandoned"
    )


async def test_list_open_work_returns_the_ids_of_the_scope(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    open_one = await stack.version(d, 1)
    await stack.version(d, 2, "indexed")  # not open: nothing to cancel
    erase = uuid.uuid4()
    c = await stack.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id, status)"
            " VALUES ($1, $2, 'tender'::ingestion.erasure_scope, $3,"
            " 'running'::ingestion.erasure_status)", uuid.uuid4(), d.tenant, erase,
        )  # fmt: skip
    finally:
        await c.close()
    got = await acts.list_open_work(str(d.tenant), str(d.tender), "tender")
    assert got == OpenWorkIds(cancel_ids=(f"ingest:{open_one}:0",), wait_ids=())
    tenant = await acts.list_open_work(str(d.tenant), str(d.tenant), "tenant")
    assert tenant == OpenWorkIds(
        cancel_ids=(f"ingest:{open_one}:0",), wait_ids=(f"erase:tender:{erase}",)
    )
    with pytest.raises(ApplicationError) as e:
        await acts.list_open_work(str(d.tenant), str(d.tender), "galaxy")
    assert e.value.type == "Unclassified"


async def test_a_bad_scope_is_an_unclassified_failure(
    stack: Stack, acts: ControlActivities
) -> None:
    d = await stack.doc()
    with pytest.raises(ApplicationError) as e:
        await acts.erase_should_proceed(str(d.tenant), str(d.tenant), "galaxy")
    assert e.value.type == "Unclassified"


# R&G's real service is the owner's: these are written, not run by the build agents.


@pytest_asyncio.fixture(loop_scope="session")
async def rg_stack() -> AsyncIterator[Stack]:
    """The real engine pointed at R&G's real service (RG_BASE_URL, default :28080)."""
    st = await open_stack(RG_URL)
    try:
        yield st
    finally:
        await st.close()


@pytest.mark.needs_rg
@pytest.mark.parametrize("tender_level", [True, False], ids=["tender", "tenant_level"])
async def test_resolve_collection_places_once_through_r_and_g(
    rg_stack: Stack, tender_level: bool
) -> None:
    """R&G's real C-I1: the first call stores the placement and writes DocumentReceived once;
    a repeat returns the stored one with ``stored_now`` 0 and writes nothing more. A
    tenant-level version (no tender) is placed too, not held (LLD 7.2)."""
    acts = ControlActivities(EngineApi(rg_stack.engine.context))
    d = await rg_stack.doc()  # only for the ids; the placement below is R&G's, not this one
    over = {} if tender_level else {"tender_id": None}
    v = await rg_stack.version(d, 1, "received", placed=False, **over)
    first = await acts.resolve_collection(*s(d.tenant, v), "")
    assert (first.kind, first.counts["stored_now"]) == ("ok", 1)
    assert first.counts["index_generation"] >= 1
    assert await rg_stack.events(v, "DocumentReceived") == 1
    again = await acts.resolve_collection(*s(d.tenant, v), "")
    assert (again.kind, again.counts["stored_now"]) == ("ok", 0)
    assert await rg_stack.events(v, "DocumentReceived") == 1
