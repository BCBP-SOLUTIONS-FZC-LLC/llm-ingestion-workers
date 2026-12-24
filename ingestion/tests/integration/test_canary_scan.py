"""W2.6, IWS-9: a canary string planted in real content must appear nowhere it must not.

The canary is written into the chunk text, the chunk title and the source object key of real rows
(Postgres 19) and real points (Qdrant). Real activities then run on a real Temporal dev server with
the real engine, the real tracing and metrics interceptors, and the guard: quarantine cleanup, the
whole document-version erase, a tender erase with many generations (so heartbeats flow), and an
engine error whose text holds the canary. The scan then looks for the canary in:

* every workflow history (events as the server stores them, under Temporal's plain converter, so
  nothing is hidden by the codec's encryption),
* every failure in those histories,
* every heartbeat the server received (details polled while the activity runs),
* every span the tracing interceptor ended,
* standard output, standard error and the Python log records (the SDK's and the engine's).

Each channel has a control: the same scan, with the canary put there on purpose, must find it.

This file plants the canary in stored rows and points (the erase and quarantine steps read and
delete them). ``parse`` and ``chunk``, which hold document text in memory, are scanned the same way
in ``test_canary_scan_ingest.py`` (a canary in the text of a real sealed document). ``enrich`` and
``embed_store`` have no real run to scan: ``embed_store`` refuses an unenriched set, and ``enrich``
is not built. Activity inputs are not planted: a workflow's own arguments are in its history by
definition, and the plain types carry no text field (``test_types_and_payloads``).
"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import pytest
from fastapicommon.logging import get_logger
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from temporalio import activity
from temporalio.client import Client, WorkflowHandle
from temporalio.contrib.opentelemetry import TracingInterceptor
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.activities._guard import run_activity
from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.erase import EraseActivities
from llm_ingestion_workers.observability.interceptor import MetricsInterceptor
from llm_ingestion_workers.types import Outcome
from tests.integration.heartbeat_probe import QUEUE, OneActivity
from tests.integration.stack import Doc, Stack

pytestmark = pytest.mark.integration
CANARY = "CANARY-5c1e7a90-must-not-leak"
GENERATIONS = 1500  # about five seconds of real Qdrant calls: several beats reach the server
log = get_logger(__name__)


@dataclass
class Sinks:
    """Everything the scan reads, by channel name."""

    histories: list[bytes] = field(default_factory=list)
    failures: list[bytes] = field(default_factory=list)
    heartbeats: list[bytes] = field(default_factory=list)
    spans: list[str] = field(default_factory=list)
    logs: str = ""

    def hits(self) -> set[str]:
        needle = CANARY.encode()
        found = {
            name
            for name, blobs in (
                ("history", self.histories),
                ("failure", self.failures),
                ("heartbeat", self.heartbeats),
            )
            if any(needle in b for b in blobs)
        }
        if any(CANARY in s for s in self.spans):
            found.add("span")
        if CANARY in self.logs:
            found.add("log")
        return found


@activity.defn(name="boom")
async def boom() -> Outcome:
    """The engine's error text holds the canary; the guard must turn it into a fixed failure."""

    async def call() -> Outcome:
        raise RuntimeError(f"row says {CANARY}")

    return await run_activity(call)


@activity.defn(name="leak_failure")
async def leak_failure() -> Outcome:
    """Control: a failure that carries the canary the way the guard forbids."""
    raise ApplicationError(f"row says {CANARY}", non_retryable=True)


@activity.defn(name="leak_heartbeat")
async def leak_heartbeat() -> Outcome:
    """Control: a heartbeat that carries the canary the way ``Beat`` forbids."""
    activity.heartbeat({"note": CANARY})
    await asyncio.sleep(1.5)
    return Outcome(kind="ok")


@pytest.fixture(scope="module")
async def temporal() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as e:
        yield e


@pytest.fixture
def exporter() -> InMemorySpanExporter:
    return InMemorySpanExporter()


def tracer_of(exporter: InMemorySpanExporter) -> Any:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer("canary")


def worker(client: Client, stack: Stack, tracer: Any) -> Worker:
    ctl = ControlActivities(EngineApi(stack.engine.context), heartbeat_every_s=0.3)
    ers = EraseActivities(EngineApi(stack.engine.context), heartbeat_every_s=0.3)
    return Worker(
        client,
        task_queue=QUEUE,
        workflows=[OneActivity],
        activities=[
            ctl.record_hold, ctl.quarantine_version, ctl.version_state, ers.fence_and_hide,
            ers.delete_points, ers.delete_rows, ers.verify, ers.ledger_and_publish,
            boom, leak_failure, leak_heartbeat,
        ],
        interceptors=[TracingInterceptor(tracer), MetricsInterceptor(QUEUE)],
    )  # fmt: skip


async def run_one(
    client: Client, sinks: Sinks, name: str, *args: Any, watch_beats: bool = False
) -> Outcome | None:
    """One real workflow run of one activity; its history, failures and beats go to ``sinks``.

    Returns the activity's ``Outcome``, or None when the run failed (the failure is in ``sinks``).
    """
    h: WorkflowHandle[OneActivity, Outcome] = await client.start_workflow(
        OneActivity.run, args=[name, list(args), 1], id=f"canary-{uuid.uuid4()}", task_queue=QUEUE
    )
    result = asyncio.ensure_future(h.result())
    while not result.done():
        if watch_beats:
            for a in (await h.describe()).raw_description.pending_activities:
                sinks.heartbeats.append(a.heartbeat_details.SerializeToString())
        await asyncio.wait({result}, timeout=0.2)
    [got] = await asyncio.gather(result, return_exceptions=True)  # a failed run is a result here
    async for ev in h.fetch_history_events():
        sinks.histories.append(ev.SerializeToString())
        for attrs in (
            "activity_task_failed_event_attributes",
            "workflow_execution_failed_event_attributes",
        ):
            if ev.HasField(attrs):
                sinks.failures.append(getattr(ev, attrs).failure.SerializeToString())
    return got if isinstance(got, Outcome) else None


def collect(sinks: Sinks, exporter: InMemorySpanExporter, caplog: Any, capfd: Any) -> Sinks:
    sinks.spans = [s.to_json() for s in exporter.get_finished_spans()]
    out, err = capfd.readouterr()
    sinks.logs = out + err + caplog.text
    return sinks


async def seed(stack: Stack) -> tuple[Doc, uuid.UUID, uuid.UUID]:
    """Canary in the text and title of 3 + 2 real chunks and in a real object key."""
    d = await stack.doc()
    done = await stack.version(d, 1, object_key=f"tenants/{d.tenant}/{CANARY}")
    await stack.make_indexed(d, done, 3, 1, CANARY)
    partial = await stack.version(d, 2)
    await stack.write_partial(d, partial, 2, 2, CANARY)
    await stack.save_placement(d, "document_version", done)
    return d, done, partial


async def test_the_canary_appears_in_no_history_failure_heartbeat_span_or_log(
    stack: Stack,
    temporal: WorkflowEnvironment,
    exporter: InMemorySpanExporter,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    caplog.set_level(logging.DEBUG)
    d, done, partial = await seed(stack)
    assert await stack.rows(d, done) == 3 and await stack.points(d, done) == 3, "planted for real"
    sinks, t, c = Sinks(), str(d.tenant), temporal.client
    async with worker(c, stack, tracer_of(exporter)):
        # quarantine: the cleanup reads and deletes the partial rows and points
        await run_one(c, sinks, "record_hold", t, str(partial), "rg_unavailable")
        await run_one(
            c, sinks, "quarantine_version", t, str(partial), "stage_failure", "embed",
            "stage_timeout", "trace-1",
        )  # fmt: skip
        assert await stack.state(d, partial) == "quarantined"
        assert await stack.rows(d, partial) == 0 and await stack.points(d, partial) == 0
        # the document-version erase, every step
        step = [t, str(done), "document_version"]
        await run_one(c, sinks, "fence_and_hide", t, str(done), "trace-1")
        await run_one(c, sinks, "delete_points", *step, watch_beats=True)
        await run_one(c, sinks, "delete_rows", *step)
        await run_one(c, sinks, "verify", *step)
        await run_one(c, sinks, "ledger_and_publish", *step, 0, 0, "trace-1")
        assert await stack.rows(d, done) == 0 and await stack.points(d, done) == 0
        # a tender erase over many generations: the beats flow while the canary points go
        d.generation = GENERATIONS
        again = await stack.version(d, 3)
        await stack.write_partial(d, again, 2, 3, CANARY)
        await stack.save_placement(d, "tender", d.tender, list(range(1, GENERATIONS + 1)))
        tender = [t, str(d.tender), "tender"]
        await run_one(c, sinks, "delete_points", *tender, watch_beats=True)
        await run_one(c, sinks, "delete_rows", *tender)
        # an engine error that holds the canary
        await run_one(c, sinks, "boom")

    collect(sinks, exporter, caplog, capfd)
    assert sinks.histories and sinks.failures, "the scan had something to read"
    assert any(b"generations_done" in b for b in sinks.heartbeats), "the server saw beats"
    assert sinks.spans, "the tracing interceptor ended spans"
    assert sinks.hits() == set(), f"the canary leaked into: {sorted(sinks.hits())}"


async def test_the_scan_finds_the_canary_in_every_channel_when_it_is_there(
    stack: Stack,
    temporal: WorkflowEnvironment,
    exporter: InMemorySpanExporter,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    """The controls: the build would fail, because each channel is read."""
    caplog.set_level(logging.DEBUG)
    sinks, tracer = Sinks(), tracer_of(exporter)
    async with worker(temporal.client, stack, tracer):
        await run_one(temporal.client, sinks, "leak_failure")
        await run_one(temporal.client, sinks, "leak_heartbeat", watch_beats=True)
        await run_one(temporal.client, sinks, "version_state", CANARY, CANARY)  # in the input
    with tracer.start_as_current_span("control") as span:
        span.set_attribute("note", CANARY)
    log.info("control", note=CANARY)
    collect(sinks, exporter, caplog, capfd)
    assert sinks.hits() == {"history", "failure", "heartbeat", "span", "log"}


def test_a_heartbeat_that_carries_text_is_cut_down_to_its_counts() -> None:
    from llm_ingestion_workers.activities._beat import counts_only

    got = counts_only({"points": 3, "note": CANARY, "ok": True, CANARY: 1, "a b": 2, "n": 4})
    assert got == {"points": 3, "n": 4}
    assert CANARY not in repr(got)
