"""The one module that imports the engine (IWD-11, IWB-1).

It holds a port, its adapter and the engine's errors and models, re-exported so the rest of
``activities/`` never names ``ingestion``.

The adapter holds the context ``bootstrap.build`` made once per process (IWA-9).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Protocol
from uuid import UUID

import ingestion.engine as _engine
from ingestion.engine import (
    Admitted,
    Cancelled,
    Chunked,
    CollectionPlacement,
    Deleted,
    EngineContext,
    EraseDecision,
    Fenced,
    Gone,
    Hold,
    HoldRecorded,
    HoldReleased,
    Interrupted,
    OpenWork,
    Parsed,
    PlacementRead,
    Published,
    Quarantine,
    Quarantined,
    ReindexPlan,
    Stored,
    Superseded,
    Verified,
    VersionState,
)

# EA-9: what a long engine function is given. The wrapper owns both (``activities/_beat.py``).
HeartbeatPort = Callable[[Mapping[str, int]], None]
StopToken = Callable[[], bool]

__all__ = [
    "Admitted",
    "Cancelled",
    "Chunked",
    "CollectionPlacement",
    "Deleted",
    "EngineApi",
    "EngineContext",
    "EnginePort",
    "EraseDecision",
    "Fenced",
    "Gone",
    "Hold",
    "HoldRecorded",
    "HoldReleased",
    "HeartbeatPort",
    "Interrupted",
    "OpenWork",
    "Parsed",
    "PlacementRead",
    "Published",
    "Quarantine",
    "Quarantined",
    "ReindexPlan",
    "StopToken",
    "Stored",
    "Superseded",
    "Verified",
    "VersionState",
]


class EnginePort(Protocol):
    """What the activity wrappers call: the engine functions built so far, by id (LLD 4.2a)."""

    async def admit_version(self, tenant_id: UUID, version_id: UUID) -> Admitted:
        """The engine's ``admit_version``."""

    async def version_state(self, tenant_id: UUID, version_id: UUID) -> VersionState:
        """The engine's ``version_state``."""

    async def resolve_collection(
        self, tenant_id: UUID, version_id: UUID, trace_id: str
    ) -> CollectionPlacement:
        """The engine's ``resolve_collection``."""

    async def parse(
        self,
        tenant_id: UUID,
        version_id: UUID,
        trace_id: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Parsed:
        """The engine's ``parse`` (engine 0.4.0)."""

    async def chunk(
        self,
        tenant_id: UUID,
        version_id: UUID,
        ir_key: str,
        trace_id: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Chunked:
        """The engine's ``chunk`` (engine 0.4.0)."""

    async def embed_store(
        self,
        tenant_id: UUID,
        version_id: UUID,
        chunk_set_key: str,
        trace_id: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Stored:
        """The engine's ``embed_store`` (engine 0.4.0)."""

    async def record_hold(self, tenant_id: UUID, version_id: UUID, reason: str) -> HoldRecorded:
        """The engine's ``record_hold``."""

    async def release_hold(self, tenant_id: UUID, version_id: UUID) -> HoldReleased:
        """The engine's ``release_hold``."""

    async def quarantine_version(
        self,
        tenant_id: UUID,
        version_id: UUID,
        reason: str,
        stage: str,
        cause: str | None,
        trace_id: str,
    ) -> Quarantined:
        """The engine's ``quarantine_version``."""

    async def supersede_after_cancel(
        self, tenant_id: UUID, version_id: UUID, trace_id: str
    ) -> Superseded:
        """The engine's ``supersede_after_cancel``."""

    async def prepare_reindex(
        self, tenant_id: UUID, version_id: UUID, request_id: UUID
    ) -> ReindexPlan:
        """The engine's ``prepare_reindex``."""

    async def erase_should_proceed(
        self, tenant_id: UUID, target_id: UUID, scope: str
    ) -> EraseDecision:
        """The engine's ``erase_should_proceed`` (the port puts the ids first)."""

    async def list_open_work(self, tenant_id: UUID, target_id: UUID, scope: str) -> OpenWork:
        """The engine's ``list_open_work`` (the port puts the ids first)."""

    async def read_placement(self, tenant_id: UUID, target_id: UUID, scope: str) -> PlacementRead:
        """The engine's ``read_placement``."""

    async def fence_and_hide(self, tenant_id: UUID, version_id: UUID, trace_id: str) -> Fenced:
        """The engine's ``fence_and_hide``."""

    async def delete_points(
        self,
        tenant_id: UUID,
        target_id: UUID,
        scope: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Deleted:
        """The engine's ``delete_points``."""

    async def delete_rows(
        self,
        tenant_id: UUID,
        target_id: UUID,
        scope: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Deleted:
        """The engine's ``delete_rows``."""

    async def delete_objects(
        self,
        tenant_id: UUID,
        target_id: UUID,
        scope: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Deleted:
        """The engine's ``delete_objects`` (engine 0.4.0)."""

    async def delete_caches(self, tenant_id: UUID, target_id: UUID, scope: str) -> Deleted:
        """The engine's ``delete_caches`` (engine 0.4.0)."""

    async def verify(self, tenant_id: UUID, target_id: UUID, scope: str) -> Verified:
        """The engine's ``verify``."""

    async def ledger_and_publish(
        self, tenant_id: UUID, target_id: UUID, scope: str, verified: Verified, trace_id: str
    ) -> Published:
        """The engine's ``ledger_and_publish``."""


ENGINE_VERSION: str = _engine.ENGINE_API_VERSION
"""The engine release this image carries, for the pod's ``engine_info``."""


class EngineApi:
    """The port over the real engine: each method is one call, with the context first."""

    def __init__(self, ctx: EngineContext) -> None:
        self._ctx = ctx

    async def admit_version(self, tenant_id: UUID, version_id: UUID) -> Admitted:
        """The engine's ``admit_version``."""
        return await _engine.admit_version(self._ctx, tenant_id, version_id)

    async def version_state(self, tenant_id: UUID, version_id: UUID) -> VersionState:
        """The engine's ``version_state``."""
        return await _engine.version_state(self._ctx, tenant_id, version_id)

    async def resolve_collection(
        self, tenant_id: UUID, version_id: UUID, trace_id: str
    ) -> CollectionPlacement:
        """The engine's ``resolve_collection``."""
        return await _engine.resolve_collection(self._ctx, tenant_id, version_id, trace_id)

    async def parse(
        self,
        tenant_id: UUID,
        version_id: UUID,
        trace_id: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Parsed:
        """The engine's ``parse``."""
        return await _engine.parse(
            self._ctx, tenant_id, version_id, heartbeat=heartbeat, stop=stop, trace_id=trace_id
        )

    async def chunk(
        self,
        tenant_id: UUID,
        version_id: UUID,
        ir_key: str,
        trace_id: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Chunked:
        """The engine's ``chunk``."""
        return await _engine.chunk(
            self._ctx, tenant_id, version_id, ir_key, heartbeat=heartbeat, stop=stop,
            trace_id=trace_id,
        )  # fmt: skip

    async def embed_store(
        self,
        tenant_id: UUID,
        version_id: UUID,
        chunk_set_key: str,
        trace_id: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Stored:
        """The engine's ``embed_store``."""
        return await _engine.embed_store(
            self._ctx, tenant_id, version_id, chunk_set_key, heartbeat=heartbeat, stop=stop,
            trace_id=trace_id,
        )  # fmt: skip

    async def record_hold(self, tenant_id: UUID, version_id: UUID, reason: str) -> HoldRecorded:
        """The engine's ``record_hold``."""
        return await _engine.record_hold(self._ctx, tenant_id, version_id, reason)

    async def release_hold(self, tenant_id: UUID, version_id: UUID) -> HoldReleased:
        """The engine's ``release_hold``."""
        return await _engine.release_hold(self._ctx, tenant_id, version_id)

    async def quarantine_version(
        self,
        tenant_id: UUID,
        version_id: UUID,
        reason: str,
        stage: str,
        cause: str | None,
        trace_id: str,
    ) -> Quarantined:
        """The engine's ``quarantine_version``."""
        return await _engine.quarantine_version(
            self._ctx, tenant_id, version_id, reason, stage, cause, trace_id=trace_id
        )

    async def supersede_after_cancel(
        self, tenant_id: UUID, version_id: UUID, trace_id: str
    ) -> Superseded:
        """The engine's ``supersede_after_cancel``."""
        return await _engine.supersede_after_cancel(self._ctx, tenant_id, version_id, trace_id)

    async def prepare_reindex(
        self, tenant_id: UUID, version_id: UUID, request_id: UUID
    ) -> ReindexPlan:
        """The engine's ``prepare_reindex``."""
        return await _engine.prepare_reindex(self._ctx, tenant_id, version_id, request_id)

    async def erase_should_proceed(
        self, tenant_id: UUID, target_id: UUID, scope: str
    ) -> EraseDecision:
        """The engine's ``erase_should_proceed``."""
        return await _engine.erase_should_proceed(self._ctx, tenant_id, scope, target_id)

    async def list_open_work(self, tenant_id: UUID, target_id: UUID, scope: str) -> OpenWork:
        """The engine's ``list_open_work``."""
        return await _engine.list_open_work(self._ctx, tenant_id, scope, target_id)

    async def read_placement(self, tenant_id: UUID, target_id: UUID, scope: str) -> PlacementRead:
        """The engine's ``read_placement``."""
        return await _engine.read_placement(self._ctx, tenant_id, scope, target_id)

    async def fence_and_hide(self, tenant_id: UUID, version_id: UUID, trace_id: str) -> Fenced:
        """The engine's ``fence_and_hide``."""
        return await _engine.fence_and_hide(self._ctx, tenant_id, version_id, trace_id)

    async def delete_points(
        self,
        tenant_id: UUID,
        target_id: UUID,
        scope: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Deleted:
        """The engine's ``delete_points``."""
        return await _engine.delete_points(
            self._ctx, tenant_id, scope, target_id, heartbeat=heartbeat, stop=stop
        )

    async def delete_rows(
        self,
        tenant_id: UUID,
        target_id: UUID,
        scope: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Deleted:
        """The engine's ``delete_rows``."""
        return await _engine.delete_rows(
            self._ctx, tenant_id, scope, target_id, heartbeat=heartbeat, stop=stop
        )

    async def delete_objects(
        self,
        tenant_id: UUID,
        target_id: UUID,
        scope: str,
        *,
        heartbeat: HeartbeatPort | None = None,
        stop: StopToken | None = None,
    ) -> Deleted:
        """The engine's ``delete_objects``."""
        return await _engine.delete_objects(
            self._ctx, tenant_id, scope, target_id, heartbeat=heartbeat, stop=stop
        )

    async def delete_caches(self, tenant_id: UUID, target_id: UUID, scope: str) -> Deleted:
        """The engine's ``delete_caches``."""
        return await _engine.delete_caches(self._ctx, tenant_id, scope, target_id)

    async def verify(self, tenant_id: UUID, target_id: UUID, scope: str) -> Verified:
        """The engine's ``verify``."""
        return await _engine.verify(self._ctx, tenant_id, scope, target_id)

    async def ledger_and_publish(
        self, tenant_id: UUID, target_id: UUID, scope: str, verified: Verified, trace_id: str
    ) -> Published:
        """The engine's ``ledger_and_publish``."""
        return await _engine.ledger_and_publish(
            self._ctx, tenant_id, scope, target_id, verified, trace_id
        )
