"""W5.5 on the real thing: ``ReindexVersionWorkflow`` with the real ``prepare_reindex``.

Real Postgres 19 with row security, real Qdrant, the real engine and a real Temporal dev server;
nothing is scripted and R&G is not needed. The workflow ends ``planned`` because the engine has no
``parse``, ``chunk``, ``enrich`` or ``embed_store`` yet: this row is partial. With
``RECORD_HISTORIES=1`` the runs' histories are written for the replay suite.
"""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest

from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import ReindexInput
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.reindex import ReindexVersionWorkflow
from tests.integration.stack import Doc, Stack
from tests.integration.support_cancel import cancel_workers
from tests.integration.support_ingest import local_server, record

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


async def test_a_quarantined_version_is_moved_to_parsing_and_its_request_runs(stack: Stack) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1, "quarantined")
    rid = await request(stack, d, v)
    assert await run(stack, d, v, rid, "reindex_planned") == names.END_PLANNED
    assert await stack.state(d, v) == "parsing"
    assert await request_status(stack, d, rid) == "running"


async def test_a_redelivery_finds_the_version_already_parsing_and_moves_nothing(
    stack: Stack,
) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1, "parsing")
    rid = await request(stack, d, v)
    assert await run(stack, d, v, rid, "reindex_redelivered") == names.END_PLANNED
    assert await stack.state(d, v) == "parsing"
    assert await request_status(stack, d, rid) == "running"


async def test_a_retry_below_an_indexed_version_is_refused_and_the_request_fails(
    stack: Stack,
) -> None:
    """The engine's S-06 refusal (a higher version is indexed) ends the workflow ``gone``."""
    d = await stack.doc()
    low = await stack.version(d, 1, "quarantined")
    high = await stack.version(d, 2)
    await stack.make_indexed(d, high, 1, 2)
    rid = await request(stack, d, low)
    assert await run(stack, d, low, rid, "reindex_refused") == names.END_GONE
    assert await stack.state(d, low) == "quarantined"
    assert await request_status(stack, d, rid) == "failed", "I-1 can be asked again"


async def test_an_indexed_version_is_not_re_run(stack: Stack) -> None:
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 1, 1)
    rid = await request(stack, d, v)
    assert await run(stack, d, v, rid, "reindex_not_mine") == names.END_NOT_MINE
    assert await stack.state(d, v) == "indexed"
