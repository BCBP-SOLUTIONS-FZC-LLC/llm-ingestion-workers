"""W2.6, IWS-9 for the functions that hold document text in memory: ``parse`` and ``chunk``.

A canary string is written into the text of a real document (headings and clauses), the document is
sealed by Platform's library into floci and read by the real engine, so the canary is for real in
the decrypted bytes, in the parser's child process, in the IR and in the chunk set in the working
bucket (the test reads both back to prove it). The real wrappers then run on a real Temporal dev
server with the real tracing and metrics interceptors, and the scan of ``test_canary_scan`` looks for
the canary in every history, every failure, every heartbeat the server received, every span and
every line of standard output, standard error and Python log. Failure paths run too: a corrupt
file, a refused key credential and a source whose key is gone. The controls of
``test_canary_scan.py`` (the same scan finds a canary that is there on purpose) cover each channel.
"""

from __future__ import annotations

import logging
import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from temporalio.contrib.opentelemetry import TracingInterceptor
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.ingest import IngestActivities
from llm_ingestion_workers.observability.interceptor import MetricsInterceptor
from tests.integration.heartbeat_probe import QUEUE, OneActivity
from tests.integration.stack import stack_is_up
from tests.integration.support_source import PDF, Rig, bao, ingest_rig
from tests.integration.test_canary_scan import CANARY, Sinks, collect, run_one, tracer_of

pytestmark = pytest.mark.integration
CORRUPT = "07-corrupt/mid-tier-buyer-guidance.truncated.pdf"
BIG_PDF = "01-born-digital-pdf-with-tables/mid-tier-contract-buyer-guidance-v1.3B.pdf"


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def rig(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[Rig]:
    if not await stack_is_up():
        pytest.skip("the stack ingestion-dev is not running")
    async with ingest_rig(tmp_path_factory.mktemp("canary-rig")) as r:
        yield r


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def temporal() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as e:
        yield e


@pytest.fixture
def exporter() -> InMemorySpanExporter:
    return InMemorySpanExporter()


def text_with_canary() -> bytes:
    lines = ["1. Definitions", f"1.1 The Supplier shall keep {CANARY} out of every record.", ""]
    lines += [
        f"2.{i} Clause {i}: {CANARY} appears here and in the next line too." for i in range(40)
    ]
    return "\n".join(lines).encode()


def worker(client, rig: Rig, tracer) -> Worker:  # type: ignore[no-untyped-def]
    port = EngineApi(rig.stack.engine.context)
    ctl, ing = (
        ControlActivities(port, heartbeat_every_s=0.3),
        IngestActivities(port, heartbeat_every_s=0.3),
    )
    return Worker(
        client,
        task_queue=QUEUE,
        workflows=[OneActivity],
        activities=[ctl.version_state, ctl.record_hold, ing.parse, ing.chunk, ing.embed_store],
        interceptors=[TracingInterceptor(tracer), MetricsInterceptor(QUEUE)],
    )


async def test_the_canary_in_a_documents_text_appears_in_no_history_failure_heartbeat_span_or_log(
    rig: Rig,
    temporal: WorkflowEnvironment,
    exporter: InMemorySpanExporter,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    caplog.set_level(logging.DEBUG)
    d = await rig.stack.doc()
    v = await rig.add(d, text_with_canary(), "text/plain", "txt")
    bad = await rig.add(d, rig.document(CORRUPT), PDF, "pdf")
    gone_key = await rig.add(d, text_with_canary(), "text/plain", "txt")
    big = await rig.add(d, rig.document(BIG_PDF), PDF, "pdf")
    t, sinks, c = str(d.tenant), Sinks(), temporal.client
    async with worker(c, rig, tracer_of(exporter)):
        parsed = await run_one(c, sinks, "parse", t, str(v), "trace-1", watch_beats=True)
        assert parsed is not None and parsed.kind == "ok"
        chunked = await run_one(c, sinks, "chunk", t, str(v), parsed.ref, "trace-1")
        assert chunked is not None and chunked.counts["chunks"] >= 1
        # the failure paths: a corrupt file, a hold, a refused reference, an unenriched set
        assert (await run_one(c, sinks, "parse", t, str(bad), "trace-2")).kind == "quarantine"  # type: ignore[union-attr]
        await run_one(c, sinks, "chunk", t, str(v), "../" + parsed.ref, "trace-1")
        await run_one(c, sinks, "embed_store", t, str(v), chunked.ref, "trace-1")
        # a long parse, so that beats reach the server while it runs (the details are counts only)
        long = await run_one(c, sinks, "parse", t, str(big), "trace-4", watch_beats=True)
        assert long is not None and long.counts["pages"] > 10
        # a source whose tenant key is gone: the key service answers, the engine quarantines
        name = f"transit/keys/tender-document-{d.tenant}"
        bao("POST", f"{name}/config", {"deletion_allowed": True})
        bao("DELETE", name)
        out = await run_one(c, sinks, "parse", t, str(gone_key), "trace-3")
        assert out is not None and out.kind == "quarantine"
    # the canary is really in what the engine holds in memory and writes to the working bucket
    ctx = rig.stack.engine.context
    assert ctx.objects is not None
    ir, chunks = await ctx.objects.get(parsed.ref), await ctx.objects.get(chunked.ref)
    assert ir is not None and CANARY.encode() in ir
    assert chunks is not None and CANARY.encode() in chunks, "planted for real"

    collect(sinks, exporter, caplog, capfd)
    assert sinks.histories and sinks.failures, "the scan had something to read"
    assert any(sinks.heartbeats), "the server saw the heartbeats of the long parse"
    assert sinks.spans, "the tracing interceptor ended spans"
    assert sinks.hits() == set(), f"the canary leaked into: {sorted(sinks.hits())}"
