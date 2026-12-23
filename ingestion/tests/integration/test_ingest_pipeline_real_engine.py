"""W2.3, W3.1, W2.1, W4.2 (part), W5.2: ``IngestVersionWorkflow`` past ``resolve_collection`` with the
real wrappers on the real engine, under a real Temporal server.

Real: Postgres 19 with row security, the engine built by ``bootstrap.build``, the stack's OpenBao
(a tenant key; objects sealed by Platform's own library; a decrypt-only token for the engine), the
real parser sandbox, the Ingestion Service's public test documents, a real Temporal dev server and
Temporal's time-skipping server (the 24 hour liveness bound is Temporal's own clock; the holds are
the engine's own answers). floci (Built only, never Proven) is the source and working bucket. R&G is
a closed port: the seeded rows carry the placement ``resolve_collection`` would have stored.

The workflow ends ``chunked`` for a ``parsing`` version and ``resolved`` for a ``received`` one:
``intake_checks`` and ``enrich`` do not exist in the engine, so nothing here reaches ``embed_store``
or an indexed version. With ``RECORD_HISTORIES=1`` each run's history is written for the replay set.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from llm_ingestion_workers.workflows import names
from tests.integration.stack import WORKING_BUCKET, Doc, stack_is_up
from tests.integration.support_ingest import (
    ingest_input,
    local_server,
    real_workers,
    record,
    skipping_server,
    start_ingest,
)
from tests.integration.support_source import CORE, DOCX, PDF, Rig, ingest_rig

pytestmark = pytest.mark.integration
SCAN = "04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"
CORRUPT = "07-corrupt/mid-tier-buyer-guidance.truncated.pdf"


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def rig(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[Rig]:
    if not await stack_is_up():
        pytest.skip(
            "the stack ingestion-dev is not running (make stack-up in the Ingestion Service)"
        )
    async with ingest_rig(tmp_path_factory.mktemp("pipeline-rig")) as r:
        yield r


async def kept(rig: Rig, d: Doc, v: uuid.UUID) -> list[str]:
    """The kinds of object a version has in the working bucket (``ir``, ``chunks``)."""
    assert rig.stack.s3 is not None
    found = await rig.stack.s3.list_versions(WORKING_BUCKET, f"{d.tenant}/ingestion/{v}/")
    return sorted({o.key.split("/")[3] for o in found})


async def activities(handle: object) -> list[str]:
    return [
        e.activity_task_scheduled_event_attributes.activity_type.name
        for e in (await handle.fetch_history()).events  # type: ignore[attr-defined]
        if e.HasField("activity_task_scheduled_event_attributes")
    ]


async def test_a_parsing_version_is_parsed_and_chunked_and_the_run_ends_before_enrich(
    rig: Rig,
) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx")
    async with local_server() as env, real_workers(env.client, rig.stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await asyncio.wait_for(h.result(), 120) == names.END_CHUNKED
        await record(h, "ingest_parse_chunk")
        assert await activities(h) == [
            "version_state", "admit_version", "resolve_collection", "parse", "chunk",
        ]  # fmt: skip
    assert await kept(rig, d, v) == ["chunks", "ir"]
    assert await rig.stack.state(d, v) == "parsing", "nothing is embedded or indexed"
    assert (await rig.stack.rows(d, v), await rig.stack.points(d, v)) == (0, 0)


async def test_a_received_version_stops_before_intake_checks_and_parses_nothing(rig: Rig) -> None:
    """S-02 is ``intake_checks``'s and it is not built: ``resolved``, as it always ended."""
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx", state="received")
    async with local_server() as env, real_workers(env.client, rig.stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await asyncio.wait_for(h.result(), 60) == names.END_RESOLVED
        assert "parse" not in await activities(h)
    assert await kept(rig, d, v) == [] and await rig.stack.state(d, v) == "received"


async def test_a_corrupt_source_is_quarantined_by_the_engine_and_the_run_ends(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORRUPT), PDF, "pdf")
    async with local_server() as env, real_workers(env.client, rig.stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await asyncio.wait_for(h.result(), 60) == names.END_QUARANTINED
        await record(h, "ingest_parse_quarantined")
        assert "quarantine_version" not in await activities(h), "the engine wrote it itself"
    assert await rig.stack.quarantine_row(d, v) == ("stage_failure", "parse", "corrupt_file")
    assert await rig.stack.events(v, "DocumentQuarantined") == 1


async def test_a_scan_with_no_ocr_route_holds_and_is_quarantined_at_the_liveness_bound(
    rig: Rig,
) -> None:
    """The engine's real answer is ``ocr_unavailable``; the day is Temporal's (time skipping)."""
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(SCAN), PDF, "pdf")
    async with skipping_server() as env, real_workers(env.client, rig.stack):
        h = await start_ingest(env.client, ingest_input(d, v))
        assert await asyncio.wait_for(h.result(), 600) == names.END_QUARANTINED
        await record(h, "ingest_parse_hold_liveness_quarantine")
    assert await rig.stack.state(d, v) == "quarantined"
    assert await rig.stack.quarantine_row(d, v) == ("stage_failure", "parse", "hold_timeout")


async def test_a_refused_key_credential_holds_for_good_and_a_cancel_ends_it_with_nothing_written(
    tmp_path: Path,
) -> None:
    """W5.2: OpenBao refuses our token. The hold is ``key_access_denied``, recorded on the row, and
    exempt from the liveness bound: the workflow waits. An operator's cancel then ends it Cancelled."""
    from temporalio.client import WorkflowFailureError
    from temporalio.exceptions import CancelledError

    from llm_ingestion_workers.activities.control import ControlActivities
    from llm_ingestion_workers.activities.engine_api import EngineApi

    if not await stack_is_up():
        pytest.skip("needs the stack ingestion-dev")
    async with ingest_rig(tmp_path, token="refused") as denied:
        d = await denied.stack.doc()
        v = await denied.add(d, denied.document(CORE), DOCX, "docx")
        acts = ControlActivities(EngineApi(denied.stack.engine.context))
        async with local_server() as env, real_workers(env.client, denied.stack):
            h = await start_ingest(env.client, ingest_input(d, v))
            for _ in range(200):  # until the workflow has recorded the engine's hold
                await asyncio.sleep(0.1)
                if (await acts.version_state(str(d.tenant), str(v))).stage == "key_access_denied":
                    break
            else:
                pytest.fail("no hold was recorded")
            await h.cancel()
            with pytest.raises(WorkflowFailureError) as e:
                await h.result()
            assert isinstance(e.value.cause, CancelledError)
            await record(h, "ingest_key_access_denied_cancelled")
        assert await denied.stack.state(d, v) == "parsing", "a cancelled run writes nothing"
        assert await kept(denied, d, v) == []


async def test_two_tenants_side_by_side_each_run_in_their_own_prefix(rig: Rig) -> None:
    """W4.2, the part that exists without ``embed_store``: row security and the key prefixes keep
    the two runs apart on one worker. The rows and points half waits for the store."""
    a, b = await rig.stack.doc(), await rig.stack.doc()
    va = await rig.add(a, rig.document(CORE), DOCX, "docx")
    vb = await rig.add(b, rig.document(CORE), DOCX, "docx")
    async with local_server() as env, real_workers(env.client, rig.stack):
        ha = await start_ingest(env.client, ingest_input(a, va))
        hb = await start_ingest(env.client, ingest_input(b, vb))
        assert await asyncio.wait_for(asyncio.gather(ha.result(), hb.result()), 120) == [
            names.END_CHUNKED, names.END_CHUNKED,
        ]  # fmt: skip
    assert rig.stack.s3 is not None
    for d, v, other in ((a, va, b), (b, vb, a)):
        mine = await rig.stack.s3.list_versions(WORKING_BUCKET, f"{d.tenant}/")
        assert {o.key.split("/")[2] for o in mine} == {str(v)}, "only this tenant's version"
        assert not any(str(other.tenant) in o.key for o in mine)
    # a version id of the other tenant, with this tenant's id: row security answers gone
    async with local_server() as env, real_workers(env.client, rig.stack):
        h = await start_ingest(env.client, ingest_input(a, vb))
        assert await asyncio.wait_for(h.result(), 60) == names.END_GONE
    assert await kept(rig, a, vb) == []
