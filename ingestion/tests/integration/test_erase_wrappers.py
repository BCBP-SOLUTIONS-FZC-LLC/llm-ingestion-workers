"""W2.1, W6.1: the erase step wrappers against the real engine on real Postgres 19 (row security,
the worker role through PgBouncer), real Qdrant, real Valkey and floci for S3 (Built only).

Only ``read_placement`` is not run here: it asks R&G's real service (C-I2), which is the owner's
(``test_engine_read_placement.py`` in the Ingestion Service is its twin). The steps after it start
from the ledger row it leaves, written with the engine's own repository call. No outcome here is
scripted: each comes from the engine's answer.

Cancel and shutdown on a real Temporal server are in ``test_heartbeat_and_stop.py``.
"""

from __future__ import annotations

import uuid

import pytest
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.erase import EraseActivities
from llm_ingestion_workers.types import Outcome
from tests.integration.stack import Stack, act, need_floci

pytestmark = pytest.mark.integration


@pytest.fixture
def acts(stack: Stack) -> EraseActivities:
    return EraseActivities(EngineApi(stack.engine.context))


def s(*ids: uuid.UUID) -> list[str]:
    return [str(i) for i in ids]


async def test_a_document_version_erase_through_the_wrappers(
    stack: Stack, acts: EraseActivities
) -> None:
    need_floci()
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 3, 1)
    await stack.save_placement(d, "document_version", v)
    await stack.put_object(f"{d.tenant}/ingestion/{v}/ir.json")
    await stack.put_object(f"{d.tenant}/ingestion/{v}/chunks.json")
    await stack.put_cache(d.tenant, "ir", f"{v}:p1")
    await stack.put_cache(d.tenant, "profile", "other")
    ids = s(d.tenant, v)

    assert await act(acts.fence_and_hide, *ids, "trace") == Outcome(
        kind="ok", counts={"found": 1, "already": 0}
    )
    assert await stack.state(d, v) == "purged"
    assert (await act(acts.fence_and_hide, *ids, "")).counts == {"found": 1, "already": 1}

    out = await act(acts.delete_points, *ids, "document_version")
    assert out.kind == "ok" and out.counts["points"] == 3
    assert await stack.points(d, v) == 0
    assert (await act(acts.delete_points, *ids, "document_version")).counts["points"] == 0

    assert (await act(acts.delete_rows, *ids, "document_version")).counts["chunk_rows"] == 3
    assert await stack.rows(d, v) == 0

    assert (await act(acts.delete_objects, *ids, "document_version")).counts["objects"] == 2
    assert await stack.objects(f"{d.tenant}/ingestion/{v}/") == 0
    assert (await act(acts.delete_objects, *ids, "document_version")).counts["objects"] == 0
    assert (await act(acts.delete_caches, *ids, "document_version")).counts["caches"] == 1
    assert await stack.caches(d.tenant) == 1, "the other key of the tenant stays"
    assert (await act(acts.delete_caches, *ids, "document_version")).counts["caches"] == 0

    assert await act(acts.verify, *ids, "document_version") == Outcome(
        kind="ok", counts={"points": 0, "rows": 0, "objects": 0, "caches": 0}
    )
    done = await act(acts.ledger_and_publish, *ids, "document_version", 0, 0, "trace")
    assert done == Outcome(kind="ok", counts={"closed": 1, "events": 1})
    assert await stack.events(v, "DocumentPurged") == 1
    again = await act(acts.ledger_and_publish, *ids, "document_version", 0, 0, "")
    assert again.counts == {"closed": 0, "events": 0}, "a repeat closes nothing and writes nothing"
    assert await stack.events(v, "DocumentPurged") == 1
    assert (await stack.ledger(d.tenant, "document_version", v))["status"] == "completed"


async def test_a_late_write_is_seen_by_verify_and_the_ledger_stays_open_as_a_hold(
    stack: Stack, acts: EraseActivities
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 2, 1)
    await stack.save_placement(d, "document_version", v)
    ids = s(d.tenant, v)
    await act(acts.fence_and_hide, *ids, "")
    await act(acts.delete_points, *ids, "document_version")
    await act(acts.delete_rows, *ids, "document_version")
    await stack.write_partial(d, v, 1)  # a late attempt writes after the first delete

    left = await act(acts.verify, *ids, "document_version")
    assert left.counts == {"points": 1, "rows": 1, "objects": 0, "caches": 0}
    held = await act(
        acts.ledger_and_publish,
        *ids,
        "document_version",
        left.counts["points"],
        left.counts["rows"],
        "",
    )
    assert held == Outcome(kind="hold", code="unclassified"), "the engine's Hold, not a close"
    assert (await stack.ledger(d.tenant, "document_version", v))["status"] != "completed"


@pytest.mark.parametrize("store", ["objects", "caches"])
async def test_a_late_object_or_cache_key_keeps_the_ledger_open_as_a_hold(
    stack: Stack, acts: EraseActivities, store: str
) -> None:
    """The close counts the four stores: what is left in S3 or Valkey is the engine's ``Hold``."""
    need_floci()
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.save_placement(d, "document_version", v)
    ids = s(d.tenant, v)
    await act(acts.fence_and_hide, *ids, "")
    if store == "objects":
        await stack.put_object(f"{d.tenant}/ingestion/{v}/late.json")
    else:
        await stack.put_cache(d.tenant, "ir", f"{v}:late")
    left = await act(acts.verify, *ids, "document_version")
    assert left.counts[store] == 1
    # the caller says zero for all four, the engine counts again and refuses
    held = await act(acts.ledger_and_publish, *ids, "document_version", 0, 0, "")
    assert held == Outcome(kind="hold", code="unclassified")
    assert (await stack.ledger(d.tenant, "document_version", v))["status"] != "completed"


async def test_a_tender_erase_through_the_wrappers_sends_no_event(
    stack: Stack, acts: EraseActivities
) -> None:
    d = await stack.doc()
    a, b = await stack.version(d, 1), await stack.version(d, 2)
    await stack.make_indexed(d, a, 2, 1)
    await stack.make_indexed(d, b, 3, 2)
    await stack.save_placement(d, "tender", d.tender)
    ids = s(d.tenant, d.tender)

    assert (await act(acts.delete_points, *ids, "tender")).counts["points"] == 5
    rows = await act(acts.delete_rows, *ids, "tender")
    assert (rows.counts["chunk_rows"], rows.counts["versions"]) == (5, 2)
    assert (await act(acts.verify, *ids, "tender")).counts == {
        "points": 0, "rows": 0, "objects": 0, "caches": 0,
    }  # fmt: skip
    done = await act(acts.ledger_and_publish, *ids, "tender", 0, 0, "")
    assert done.counts == {"closed": 1, "events": 0}


async def test_steps_run_before_a_placement_is_saved_are_unclassified_failures(
    stack: Stack, acts: EraseActivities
) -> None:
    """The step order is wrong: the engine's ``ValueError`` is a defect, never a retry or a hold."""
    need_floci()
    d = await stack.doc()
    for call in (
        act(acts.delete_points, *s(d.tenant, uuid.uuid4()), "document_version"),
        act(acts.delete_points, *s(d.tenant, d.tenant), "tenant"),
        act(acts.delete_objects, *s(d.tenant, d.tenant), "tenant"),
        act(acts.delete_caches, *s(d.tenant, d.tenant), "tenant"),
        act(acts.verify, *s(d.tenant, d.tenant), "tenant"),
    ):
        with pytest.raises(ApplicationError) as e:
            await call
        assert e.value.type == "Unclassified"


async def test_fence_of_a_version_never_received_and_a_close_without_a_placement_is_refused(
    stack: Stack, acts: EraseActivities
) -> None:
    """The engine counts again before it closes and will not close an erase that never read its
    placement (``verify`` raises ``ValueError``): a defect, so ``Unclassified``, and no ledger row."""
    d = await stack.doc()
    ghost = uuid.uuid4()
    assert (await act(acts.fence_and_hide, *s(d.tenant, ghost), "")).counts == {
        "found": 0,
        "already": 0,
    }
    with pytest.raises(ApplicationError) as e:
        await act(acts.ledger_and_publish, *s(d.tenant, ghost), "document_version", 0, 0, "")
    assert e.value.type == "Unclassified"


async def test_a_tenant_delete_for_a_tenant_not_being_purged_removes_nothing(
    stack: Stack, acts: EraseActivities
) -> None:
    """Engine 0.4.0 (the tenant hardening): a tenant scope delete runs only while the registry says
    `purging` with the soak run out. A caller that skipped the gate, or a forged input, deletes
    nothing: the engine's ``ValueError`` is ``Unclassified`` here, and the data is all still there.
    Real Postgres, Qdrant, Valkey and floci; no step is scripted."""
    need_floci()
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 2, 1)
    await stack.save_placement(d, "tenant", d.tenant)
    await stack.put_object(f"{d.tenant}/ingestion/{v}/ir.json")
    await stack.put_cache(d.tenant, "ir", f"{v}:p1")
    for status in ("active", None):  # a registry that says so, and a tenant it never heard of
        if status:
            await stack.registry(d.tenant, status)
        for step in (acts.delete_points, acts.delete_rows, acts.delete_objects, acts.delete_caches):
            with pytest.raises(ApplicationError) as e:
                await act(step, *s(d.tenant, d.tenant), "tenant")
            assert e.value.type == "Unclassified"
        with pytest.raises(ApplicationError):
            await act(acts.ledger_and_publish, *s(d.tenant, d.tenant), "tenant", 0, 0, "")
    assert await stack.points(d, v) == 2 and await stack.rows(d, v) == 2
    assert await stack.objects(f"{d.tenant}/") == 1 and await stack.caches(d.tenant) == 1
    # still inside its soak: also refused, then past it the same call deletes
    await stack.purge_intent(d.tenant, left_s=3600)
    with pytest.raises(ApplicationError):
        await act(acts.delete_points, *s(d.tenant, d.tenant), "tenant")
    await stack.purge_intent(d.tenant, left_s=0)
    out = await act(acts.delete_points, *s(d.tenant, d.tenant), "tenant")
    assert out.kind == "ok" and out.counts["points"] == 2
