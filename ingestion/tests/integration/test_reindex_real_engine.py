"""W5.5 on the real thing: ``ReindexVersionWorkflow`` with the real ``prepare_reindex``, ``parse``
and ``chunk``.

Real Postgres 19 with row security, real Qdrant, the real engine, the stack's OpenBao and sealed
test documents (floci for the buckets: Built only), and a real Temporal dev server; nothing is
scripted and R&G is not needed. After the plan the workflow runs the steps the engine has and ends
``chunked``, before ``enrich`` (not built): a retried version is parsed and chunked, not indexed.
The four histories recorded before the steps existed (``reindex_planned`` and the rest) stay in the
replay set, as they were. With ``RECORD_HISTORIES=1`` the new runs' histories are written too.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
import pytest_asyncio

from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import ReindexInput
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.reindex import ReindexVersionWorkflow
from tests.integration.stack import WORKING_BUCKET, Doc, Stack, stack_is_up
from tests.integration.support_cancel import cancel_workers
from tests.integration.support_ingest import local_server, record
from tests.integration.support_source import CORE, DOCX, PDF, Rig, ingest_rig

pytestmark = pytest.mark.integration


async def request(stack: Stack, d: Doc, v: uuid.UUID) -> uuid.UUID:
    """I-1's row: a pending ``reindex_request`` (the route is the Ingestion Service's, not ours)."""
    rid = uuid.uuid4()
    async with stack.tenant_conn(d.tenant) as c:
        await c.execute(
            "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id,"
            " reason, requested_by, status) VALUES ($1, $2, $3, 'manual_retry', 'tender',"
            " 'pending'::ingestion.reindex_status)",
            rid,
            d.tenant,
            v,
        )
    return rid


async def request_status(stack: Stack, d: Doc, rid: uuid.UUID) -> str:
    async with stack.tenant_conn(d.tenant) as c:
        return str(
            await c.fetchval(
                "SELECT status::text FROM ingestion.reindex_request WHERE request_id = $1", rid
            )
        )


async def run(stack: Stack, d: Doc, v: uuid.UUID, rid: uuid.UUID, name: str) -> str:
    inp = ReindexInput(str(d.tenant), str(v), 1, "trace-wg", "corr-wg", str(rid))
    async with local_server() as env, cancel_workers(env.client, stack, [ReindexVersionWorkflow]):
        h = await env.client.start_workflow(
            ReindexVersionWorkflow.run,
            inp,
            id=f"ingest:{v}:1",
            task_queue=INGEST_QUEUE,
            execution_timeout=timedelta(days=1),
        )
        end: str = await h.result()
        await record(h, name)
    return end


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def rig(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[Rig]:
    if not await stack_is_up():
        pytest.skip(
            "the stack ingestion-dev is not running (make stack-up in the Ingestion Service)"
        )
    async with ingest_rig(tmp_path_factory.mktemp("reindex-rig")) as r:
        yield r


async def kept(rig: Rig, d: Doc, v: uuid.UUID) -> list[str]:
    assert rig.stack.s3 is not None
    found = await rig.stack.s3.list_versions(WORKING_BUCKET, f"{d.tenant}/ingestion/{v}/")
    return sorted({o.key.split("/")[3] for o in found})


async def test_a_quarantined_version_is_moved_to_parsing_parsed_and_chunked(rig: Rig) -> None:
    """The retry of a version an earlier attempt quarantined (its row is a real source document)."""
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx", state="quarantined")
    rid = await request(rig.stack, d, v)
    assert await run(rig.stack, d, v, rid, "reindex_parse_chunk") == names.END_CHUNKED
    assert await rig.stack.state(d, v) == "parsing", "S-06; the version is not indexed"
    assert await request_status(rig.stack, d, rid) == "running"
    assert await kept(rig, d, v) == ["chunks", "ir"]


async def test_a_redelivery_finds_the_version_already_parsing_and_parses_it_again(
    rig: Rig,
) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx")
    rid = await request(rig.stack, d, v)
    assert await run(rig.stack, d, v, rid, "reindex_redelivered_chunked") == names.END_CHUNKED
    assert await rig.stack.state(d, v) == "parsing"
    assert await request_status(rig.stack, d, rid) == "running"


async def test_a_retry_whose_source_is_bad_again_is_quarantined_by_the_engine(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(
        d, rig.document("07-corrupt/mid-tier-buyer-guidance.truncated.pdf"), PDF, "pdf",
        state="quarantined",
    )  # fmt: skip
    rid = await request(rig.stack, d, v)
    assert await run(rig.stack, d, v, rid, "reindex_quarantined_again") == names.END_QUARANTINED
    assert await rig.stack.state(d, v) == "quarantined"
    assert (await rig.stack.quarantine_row(d, v))[2] == "corrupt_file"


async def test_a_retry_below_an_indexed_version_is_refused_and_the_request_fails(
    rig: Rig,
) -> None:
    stack = rig.stack
    """The engine's S-06 refusal (a higher version is indexed) ends the workflow ``gone``."""
    d = await stack.doc()
    low = await stack.version(d, 1, "quarantined")
    high = await stack.version(d, 2)
    await stack.make_indexed(d, high, 1, 2)
    rid = await request(stack, d, low)
    assert await run(stack, d, low, rid, "reindex_refused") == names.END_GONE
    assert await stack.state(d, low) == "quarantined"
    assert await request_status(stack, d, rid) == "failed", "I-1 can be asked again"


async def test_an_indexed_version_is_not_re_run(rig: Rig) -> None:
    stack = rig.stack
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 1, 1)
    rid = await request(stack, d, v)
    assert await run(stack, d, v, rid, "reindex_not_mine") == names.END_NOT_MINE
    assert await stack.state(d, v) == "indexed"
