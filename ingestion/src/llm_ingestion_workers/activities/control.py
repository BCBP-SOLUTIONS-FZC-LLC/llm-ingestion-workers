"""Wrappers of the engine functions built so far (LLD 4.2a, 7.2).

One class holds the port so each activity is one line over the guard (IWA-9: no state between
calls). The worker registers the bound methods; timeouts and attempts are in ``tuning``.
The ids arrive as strings from Temporal and become UUIDs inside the guard, so a malformed id ends
as the guard's ``unclassified`` failure, not as a crash outside it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

from temporalio import activity
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers.activities._beat import interval_of, pumping
from llm_ingestion_workers.activities._guard import run_activity
from llm_ingestion_workers.activities.engine_api import (
    Admitted,
    CollectionPlacement,
    EnginePort,
    EraseDecision,
    HoldRecorded,
    HoldReleased,
    OpenWork,
    Quarantined,
    ReindexPlan,
    Superseded,
    VersionState,
)
from llm_ingestion_workers.errors import (
    CANCEL_ID,
    MESSAGES,
    REFUSE_CODES,
    SOAK_WAIT,
    UNCLASSIFIED_TYPE,
    WAIT_ID,
    closed,
)
from llm_ingestion_workers.types import OpenWorkIds, Outcome, VersionView


def admitted(a: Admitted) -> Outcome:
    """``wait`` carries seconds, never a queue position."""
    return Outcome(kind="ok") if a.admitted else Outcome(kind="wait", seconds=a.wait_s)


def view_of(s: VersionState) -> VersionView:
    """The engine's answer as plain codes, whole: the tombstone and the hold are kept."""
    return VersionView(
        state=s.state,
        tombstone=s.tombstone or "",
        hold_reason=s.hold_reason or "",
        role_version=s.role_version,
        has_collection=s.has_collection,
    )


def outcome_of_view(v: VersionView) -> Outcome:
    """What a workflow sees: the state is the code and the hold reason (if any) is the stage.

    The tombstone is a count (``tombstoned``), because no workflow branch needs its name. A
    workflow that does is a change here, and the view already holds it.
    """
    return Outcome(
        kind="ok",
        code=v.state,
        stage=v.hold_reason,
        counts={
            "role_version": v.role_version,
            "has_collection": int(v.has_collection),
            "tombstoned": int(bool(v.tombstone)),
        },
    )


def state_of(s: VersionState) -> Outcome:
    """The engine's ``VersionState`` as the ``Outcome`` of ``version_state``."""
    return outcome_of_view(view_of(s))


def open_work_ids(w: OpenWork) -> OpenWorkIds:
    """The ids, each matched against its shape (IWB-9).

    One that does not match is not dropped (an erase that cancelled less than it should would go
    on): the ``ValueError`` ends in the guard's ``Unclassified`` failure, which logs the type only,
    and after its attempts the workflow holds with an alert (LLD 4.4, last row).
    """
    if not all(CANCEL_ID.fullmatch(i) for i in w.cancel_ids) or not all(
        WAIT_ID.fullmatch(i) for i in w.wait_ids
    ):
        raise ValueError("an open-work id is outside the known shapes")
    return OpenWorkIds(cancel_ids=tuple(w.cancel_ids), wait_ids=tuple(w.wait_ids))


def placed(p: CollectionPlacement) -> Outcome:
    """Counts only: later steps read the placement from the row, so no id enters history."""
    return Outcome(
        kind="ok",
        counts={"index_generation": p.index_generation, "stored_now": int(p.stored_now)},
    )


def hold_recorded(h: HoldRecorded) -> Outcome:
    """The code is the recorded reason, which may differ from the asked one (closed list)."""
    return Outcome(kind="ok", code=h.hold_reason, counts={"set": int(h.set), "alert": int(h.alert)})


def hold_released(h: HoldReleased) -> Outcome:
    """Whether this call cleared a hold."""
    return Outcome(kind="ok", counts={"released": int(h.released)})


def quarantined(q: Quarantined) -> Outcome:
    """The version is quarantined, by this call or an earlier one (``already``)."""
    return Outcome(
        kind="quarantine",
        code=q.reason,
        stage=q.stage,
        counts={"failure_count": q.failure_count, "already": int(q.already)},
    )


def superseded(s: Superseded) -> Outcome:
    """What was removed, and whether this was a repeat."""
    return Outcome(
        kind="ok",
        counts={
            "points_removed": s.points_removed,
            "rows_removed": s.rows_removed,
            "already": int(s.already),
        },
    )


def reindex_plan(p: ReindexPlan) -> Outcome:
    """The plan: whether to keep the IR, the request number, and whether this call moved it."""
    return Outcome(
        kind="ok",
        counts={"keep_ir": int(p.keep_ir), "attempt": p.attempt, "moved": int(p.moved)},
    )


def erase_decision(d: EraseDecision) -> Outcome:
    """Fails closed: only ``proceed`` is ``ok``; a decision this code does not know is a refusal.

    ``abandon`` is ``gone``: the registry no longer says ``purging``, so the erase ends quietly.
    """
    if d.decision == "proceed":
        return Outcome(kind="ok", code="proceed")
    if d.decision == "abandon":
        return Outcome(kind="gone", code="abandoned")
    if d.decision == "wait":
        # Only the soak's code is kept: any other (or none) is IAM's, and counts toward a refusal.
        return Outcome(
            kind="wait", code=SOAK_WAIT if d.code == SOAK_WAIT else "", seconds=d.seconds
        )
    code = closed(d.code, REFUSE_CODES) if d.decision == "refuse" else "unclassified"
    return Outcome(kind="refuse", code=code)


class ControlActivities:
    """The wrappers over an ``EnginePort``; ``resolve_collection`` is a work activity."""

    def __init__(self, engine: EnginePort, *, heartbeat_every_s: float | None = None) -> None:
        self._engine = engine
        self._every = heartbeat_every_s  # tests shorten it; the default is a third of the timeout

    @staticmethod
    async def _run[T](
        method: Callable[..., Awaitable[T]],
        to_outcome: Callable[[T], Outcome],
        ids: tuple[str, ...],
        *rest: Any,
        **named: Any,
    ) -> Outcome:
        async def call() -> Outcome:
            return to_outcome(await method(*map(UUID, ids), *rest, **named))

        return await run_activity(call)

    @activity.defn(name="admit_version")
    async def admit_version(self, tenant_id: str, version_id: str) -> Outcome:
        """The engine's ``admit_version``."""
        return await self._run(self._engine.admit_version, admitted, (tenant_id, version_id))

    @activity.defn(name="version_state")
    async def version_state(self, tenant_id: str, version_id: str) -> Outcome:
        """The engine's ``version_state``."""
        return await self._run(self._engine.version_state, state_of, (tenant_id, version_id))

    @activity.defn(name="resolve_collection")
    async def resolve_collection(self, tenant_id: str, version_id: str, trace_id: str) -> Outcome:
        """The engine's ``resolve_collection``."""
        return await self._run(
            self._engine.resolve_collection, placed, (tenant_id, version_id), trace_id
        )

    @activity.defn(name="record_hold")
    async def record_hold(self, tenant_id: str, version_id: str, reason: str) -> Outcome:
        """The engine's ``record_hold``."""
        return await self._run(
            self._engine.record_hold, hold_recorded, (tenant_id, version_id), reason
        )

    @activity.defn(name="release_hold")
    async def release_hold(self, tenant_id: str, version_id: str) -> Outcome:
        """The engine's ``release_hold``."""
        return await self._run(self._engine.release_hold, hold_released, (tenant_id, version_id))

    @activity.defn(name="quarantine_version")
    async def quarantine_version(
        self,
        tenant_id: str,
        version_id: str,
        reason: str,
        stage: str,
        cause: str | None,
        trace_id: str,
    ) -> Outcome:
        """The engine's ``quarantine_version``; heartbeats in the background (LLD 5.6, IWA-3)."""
        return await pumping(
            lambda: self._run(
                self._engine.quarantine_version,
                quarantined,
                (tenant_id, version_id),
                reason,
                stage,
                cause,
                trace_id,
            ),
            self._every or interval_of("quarantine_version"),
        )

    @activity.defn(name="supersede_after_cancel")
    async def supersede_after_cancel(
        self, tenant_id: str, version_id: str, trace_id: str
    ) -> Outcome:
        """Only after ``await_closed`` returned ``closed``; heartbeats in the background."""
        return await pumping(
            lambda: self._run(
                self._engine.supersede_after_cancel, superseded, (tenant_id, version_id), trace_id
            ),
            self._every or interval_of("supersede_after_cancel"),
        )

    @activity.defn(name="prepare_reindex")
    async def prepare_reindex(self, tenant_id: str, version_id: str, request_id: str) -> Outcome:
        """A refused request is ``gone`` with the engine's reason as the code."""
        return await self._run(
            self._engine.prepare_reindex, reindex_plan, (tenant_id, version_id, request_id)
        )

    @activity.defn(name="erase_should_proceed")
    async def erase_should_proceed(self, tenant_id: str, target_id: str, scope: str) -> Outcome:
        """The gate of an erase (EA-8); ``scope`` is checked by the engine."""
        return await self._run(
            self._engine.erase_should_proceed,
            erase_decision,
            (tenant_id, target_id),
            scope=scope,
        )

    @activity.defn(name="list_open_work")
    async def list_open_work(self, tenant_id: str, target_id: str, scope: str) -> OpenWorkIds:
        """The workflows an erase cancels and the erases a tenant erase waits for (EA-5).

        It returns ``OpenWorkIds``, not an ``Outcome``: this engine function has no hold,
        quarantine or gone answer, only ids or an error. Should it ever answer one, the call
        fails as ``Unclassified`` rather than return ids it did not read.
        """
        found: list[OpenWorkIds] = []

        async def call() -> Outcome:
            work = await self._engine.list_open_work(UUID(tenant_id), UUID(target_id), scope)
            found.append(open_work_ids(work))
            return Outcome(kind="ok")

        out = await run_activity(call)
        if out.kind != "ok" or not found:
            raise ApplicationError(
                MESSAGES[UNCLASSIFIED_TYPE], type=UNCLASSIFIED_TYPE, non_retryable=False
            )
        return found[0]
