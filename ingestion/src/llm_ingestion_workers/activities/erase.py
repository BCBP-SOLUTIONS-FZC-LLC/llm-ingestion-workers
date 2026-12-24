"""Wrappers of the engine's erase steps (LLD 6.3, 7.2, 5.6): the erase role's work queue.

Each step is an ``Outcome`` of counts, so the workflow's one ``call`` helper reads them all. The
four steps with a 30 s heartbeat timeout (``fence_and_hide``, ``delete_points``, ``delete_rows``,
``verify``) heartbeat in the background; the two that delete also get the engine's heartbeat port
and stop token, so a cancellation or a ``SIGTERM`` ends them at the next boundary (IWA-3, IWA-4).
``read_placement`` and ``ledger_and_publish`` have no heartbeat timeout and are one plain call.

Never quarantine for an erase (LLD 7.2). Since engine 0.4.0 every step serves the scopes
``document_version``, ``tender`` and ``tenant``, and ``delete_objects`` (S3, heartbeat port and stop
token) and ``delete_caches`` (Valkey, a short call with the background beat only) exist.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from uuid import UUID

from temporalio import activity

from llm_ingestion_workers.activities._beat import interval_of, pumping, stoppable
from llm_ingestion_workers.activities._guard import run_activity
from llm_ingestion_workers.activities.engine_api import (
    Deleted,
    EnginePort,
    Fenced,
    HeartbeatPort,
    PlacementRead,
    Published,
    StopToken,
    Verified,
)
from llm_ingestion_workers.types import Outcome


def placement_read(p: PlacementRead) -> Outcome:
    """Counts only: the placement stays in the ledger row, no id enters history."""
    return Outcome(
        kind="ok",
        counts={
            "collections": p.collections,
            "generations": p.generations,
            "from_saved": p.from_saved,
        },
    )


def fenced(f: Fenced) -> Outcome:
    """Whether the version existed, and whether this was a repeat."""
    return Outcome(kind="ok", counts={"found": int(f.found), "already": int(f.already)})


def deleted(d: Deleted) -> Outcome:
    """What this call removed; zero on a repeat."""
    return Outcome(
        kind="ok",
        counts={
            "points": d.points,
            "chunk_rows": d.chunk_rows,
            "versions": d.versions,
            "tombstones": d.tombstones,
            "objects": d.objects,
            "caches": d.caches,
        },
    )


def verified(v: Verified) -> Outcome:
    """What is left in the four stores; the workflow retries until all are zero (LLD 6.3)."""
    return Outcome(
        kind="ok",
        counts={"points": v.points, "rows": v.rows, "objects": v.objects, "caches": v.caches},
    )


def published(p: Published) -> Outcome:
    """``closed`` is true for the call that completed the ledger row."""
    return Outcome(kind="ok", counts={"closed": int(p.closed), "events": p.events})


class EraseActivities:
    """The erase wrappers over an ``EnginePort``; one pool, no state between calls (IWA-9)."""

    def __init__(self, engine: EnginePort, *, heartbeat_every_s: float | None = None) -> None:
        self._engine = engine
        self._every = heartbeat_every_s  # tests shorten it; the default is a third of the timeout

    def _beat_s(self, name: str) -> float:
        return self._every or interval_of(name)

    async def _plain(self, name: str, call: Callable[[], Awaitable[Outcome]]) -> Outcome:
        """A step with no heartbeat port: the background beat only."""
        return await run_activity(lambda: pumping(call, self._beat_s(name)))

    async def _long(
        self,
        name: str,
        call: Callable[[HeartbeatPort, StopToken], Awaitable[Outcome]],
    ) -> Outcome:
        """A step that takes the port and the token."""
        return await run_activity(lambda: stoppable(call, self._beat_s(name)))

    @activity.defn(name="read_placement")
    async def read_placement(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """Save the scope's placement in the ledger (R&G's C-I2); no heartbeat timeout."""

        async def call() -> Outcome:
            got = await self._engine.read_placement(UUID(tenant_id), UUID(target_id), scope)
            return placement_read(got)

        return await run_activity(call)

    @activity.defn(name="fence_and_hide")
    async def fence_and_hide(self, tenant_id: str, version_id: str, trace_id: str) -> Outcome:
        """Document scope only: purge the row and hide its points and rows."""

        async def call() -> Outcome:
            got = await self._engine.fence_and_hide(UUID(tenant_id), UUID(version_id), trace_id)
            return fenced(got)

        return await self._plain("fence_and_hide", call)

    @activity.defn(name="delete_points")
    async def delete_points(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """Delete the scope's points; stops at the next generation on cancel or shutdown."""

        async def call(heartbeat: HeartbeatPort, stop: StopToken) -> Outcome:
            got = await self._engine.delete_points(
                UUID(tenant_id), UUID(target_id), scope, heartbeat=heartbeat, stop=stop
            )
            return deleted(got)

        return await self._long("delete_points", call)

    @activity.defn(name="delete_rows")
    async def delete_rows(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """Delete the scope's rows in one transaction; the token is read before it starts."""

        async def call(heartbeat: HeartbeatPort, stop: StopToken) -> Outcome:
            got = await self._engine.delete_rows(
                UUID(tenant_id), UUID(target_id), scope, heartbeat=heartbeat, stop=stop
            )
            return deleted(got)

        return await self._long("delete_rows", call)

    @activity.defn(name="delete_objects")
    async def delete_objects(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """Delete the scope's object versions in our working bucket, never Tender's source.

        Stops at the next prefix on cancel or shutdown.
        """

        async def call(heartbeat: HeartbeatPort, stop: StopToken) -> Outcome:
            got = await self._engine.delete_objects(
                UUID(tenant_id), UUID(target_id), scope, heartbeat=heartbeat, stop=stop
            )
            return deleted(got)

        return await self._long("delete_objects", call)

    @activity.defn(name="delete_caches")
    async def delete_caches(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """Delete the scope's cache keys; short, so the background beat only (no port)."""

        async def call() -> Outcome:
            return deleted(
                await self._engine.delete_caches(UUID(tenant_id), UUID(target_id), scope)
            )

        return await self._plain("delete_caches", call)

    @activity.defn(name="verify")
    async def verify(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """Count what is left in Qdrant and Postgres."""

        async def call() -> Outcome:
            return verified(await self._engine.verify(UUID(tenant_id), UUID(target_id), scope))

        return await self._plain("verify", call)

    @activity.defn(name="ledger_and_publish")
    async def ledger_and_publish(
        self, tenant_id: str, target_id: str, scope: str, points_left: int, rows_left: int,
        trace_id: str, objects_left: int = 0, caches_left: int = 0,
    ) -> Outcome:  # fmt: skip
        """Close the ledger and publish. A non-zero count is the engine's ``Hold``, not a close.

        The last two arguments are new with engine 0.4.0 and default to zero, so a call recorded
        with six arguments still decodes.
        """

        async def call() -> Outcome:
            got = await self._engine.ledger_and_publish(
                UUID(tenant_id), UUID(target_id), scope,
                Verified(points_left, rows_left, objects_left, caches_left), trace_id,
            )  # fmt: skip
            return published(got)

        return await run_activity(call)
