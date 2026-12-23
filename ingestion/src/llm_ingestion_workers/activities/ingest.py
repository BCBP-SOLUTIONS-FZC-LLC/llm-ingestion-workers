"""Wrappers of the engine's ingest stages: ``parse``, ``chunk``, ``embed_store`` (LLD 5.6, 7).

All three are long, so each takes the engine's heartbeat port and stop token (EA-9, IWB-8) and
beats in the background every third of its heartbeat timeout (IWA-3). A cancellation or a
``SIGTERM`` sets the token and the call ends at its next page, section or batch boundary
(``_beat.stoppable``); what the engine raises is mapped once by the guard (IWB-9, IWS-6).

What goes back to the workflow is counts, the object key of what the stage wrote (an id: the IR,
the chunk set) and, for ``embed_store``, the workflow ids to cancel. No text (IWB-5): the keys are
matched against their exact shape before they enter an ``Outcome``, and the workflow's own
argument is matched again before it is handed back to the engine.

``parse`` is the one activity that decides the ingest worker's shape (LLD 7.3): one slot per pod,
7,200 s per attempt, one 9,000 s budget for all attempts (the workflow schedules that), three
attempts, ``WAIT_CANCELLATION_COMPLETED``. The engine's quarantines (a bad file, a cap, an integrity
failure) arrive as ``Outcome(kind="quarantine")``; a key service or Gateway that is down arrives as
a hold; a purged or superseded version arrives as ``gone``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from uuid import UUID

from temporalio import activity

from llm_ingestion_workers.activities._beat import interval_of, stoppable
from llm_ingestion_workers.activities._guard import run_activity
from llm_ingestion_workers.activities.engine_api import (
    Chunked,
    EnginePort,
    HeartbeatPort,
    Parsed,
    StopToken,
    Stored,
)
from llm_ingestion_workers.errors import CANCEL_ID, check_ref
from llm_ingestion_workers.types import Outcome


def parsed(p: Parsed, tenant_id: str, version_id: str) -> Outcome:
    """Counts and the IR's key; the key must be this version's own ``ir/{sha256}.json``."""
    return Outcome(
        kind="ok",
        ref=check_ref(p.ir_key, "ir", tenant_id, version_id),
        counts={
            "pages": p.pages,
            "pages_needs_review": p.pages_needs_review,
            "ocr_pages": p.ocr_pages,
            "ocr_calls": p.ocr_calls,
            "cache_hits": p.cache_hits,
        },
    )


def chunked(c: Chunked, tenant_id: str, version_id: str) -> Outcome:
    """The chunk count and the chunk set's key (``chunks/{sha256}.json`` of this version)."""
    return Outcome(
        kind="ok",
        ref=check_ref(c.chunk_set_key, "chunks", tenant_id, version_id),
        counts={"chunks": c.chunks},
    )


def stored(s: Stored) -> Outcome:
    """What the store did, and the lower versions to cancel (EA-7), each matched to its shape.

    An id outside ``ingest:{uuid}:{n}`` is not dropped (a supersession that skipped one would go
    on): the ``ValueError`` ends in the guard's ``Unclassified`` failure, and after its attempts
    the step holds with an alert (LLD 4.5, IWB-9).
    """
    if not all(CANCEL_ID.fullmatch(i) and i.startswith("ingest:") for i in s.cancel_ids):
        raise ValueError("a cancel id is outside the known shapes")
    return Outcome(
        kind="ok",
        counts={
            "chunks": s.chunks,
            "committed": int(s.committed),
            "indexed_notified": int(s.indexed_notified),
        },
        ids=tuple(s.cancel_ids),
    )


class IngestActivities:
    """The ingest role's long work activities over an ``EnginePort``; no state between calls."""

    def __init__(self, engine: EnginePort, *, heartbeat_every_s: float | None = None) -> None:
        self._engine = engine
        self._every = heartbeat_every_s  # tests shorten it; the default is a third of the timeout

    async def _long(
        self, name: str, call: Callable[[HeartbeatPort, StopToken], Awaitable[Outcome]]
    ) -> Outcome:
        return await run_activity(lambda: stoppable(call, self._every or interval_of(name)))

    @activity.defn(name="parse")
    async def parse(self, tenant_id: str, version_id: str, trace_id: str) -> Outcome:
        """Read the verified source, parse it, write the IR; stops at the next page boundary."""

        async def call(heartbeat: HeartbeatPort, stop: StopToken) -> Outcome:
            got = await self._engine.parse(
                UUID(tenant_id), UUID(version_id), trace_id, heartbeat=heartbeat, stop=stop
            )
            return parsed(got, str(UUID(tenant_id)), str(UUID(version_id)))

        return await self._long("parse", call)

    @activity.defn(name="chunk")
    async def chunk(self, tenant_id: str, version_id: str, ir_ref: str, trace_id: str) -> Outcome:
        """Cut the IR named by ``ir_ref`` into the chunk set (CH-1 to CH-10)."""

        async def call(heartbeat: HeartbeatPort, stop: StopToken) -> Outcome:
            tenant, version = str(UUID(tenant_id)), str(UUID(version_id))
            got = await self._engine.chunk(
                UUID(tenant_id), UUID(version_id), check_ref(ir_ref, "ir", tenant, version),
                trace_id, heartbeat=heartbeat, stop=stop,
            )  # fmt: skip
            return chunked(got, tenant, version)

        return await self._long("chunk", call)

    @activity.defn(name="embed_store")
    async def embed_store(
        self, tenant_id: str, version_id: str, set_ref: str, trace_id: str
    ) -> Outcome:
        """Embed and store the enriched chunk set named by ``set_ref`` (ING 7.7, steps 1 to 11)."""

        async def call(heartbeat: HeartbeatPort, stop: StopToken) -> Outcome:
            tenant, version = str(UUID(tenant_id)), str(UUID(version_id))
            got = await self._engine.embed_store(
                UUID(tenant_id), UUID(version_id), check_ref(set_ref, "chunks", tenant, version),
                trace_id, heartbeat=heartbeat, stop=stop,
            )  # fmt: skip
            return stored(got)

        return await self._long("embed_store", call)
