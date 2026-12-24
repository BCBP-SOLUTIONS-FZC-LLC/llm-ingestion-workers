"""W1.3: one test per row of LLD 4.4, with the engine's real error classes and real models.

Rows with no engine class behind them today are not tested here and are listed in the report:
``Transient`` (the engine surfaces no such class) and the Temporal timeouts (Temporal raises them
outside the guard). ``Interrupted`` is not a row of LLD 4.4; it is handled as the engine's own
snapshot says (retryable).
"""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from temporalio.exceptions import ApplicationError, CancelledError

from llm_ingestion_workers.activities._guard import run_activity
from llm_ingestion_workers.activities.control import (
    ControlActivities,
    admitted,
    erase_decision,
    hold_recorded,
    hold_released,
    placed,
    reindex_plan,
    state_of,
    superseded,
)
from llm_ingestion_workers.activities.control import quarantined as quarantined_outcome
from llm_ingestion_workers.activities.engine_api import (
    Admitted,
    Cancelled,
    CollectionPlacement,
    EraseDecision,
    Gone,
    Hold,
    HoldRecorded,
    HoldReleased,
    Interrupted,
    Quarantine,
    Quarantined,
    ReindexPlan,
    Superseded,
    VersionState,
)
from llm_ingestion_workers.types import Outcome

SECRET = "tenant-4711 secret document text"


def raising(exc: BaseException):  # type: ignore[no-untyped-def]
    async def call() -> Outcome:
        raise exc

    return call


async def test_success_passes_the_outcome_through() -> None:
    async def call() -> Outcome:
        return Outcome(kind="ok", counts={"n": 1})

    assert await run_activity(call) == Outcome(kind="ok", counts={"n": 1})


async def test_hold_is_a_normal_result_with_its_code() -> None:
    assert await run_activity(raising(Hold("rg_unavailable"))) == Outcome(
        kind="hold", code="rg_unavailable"
    )


async def test_a_hold_code_outside_the_list_becomes_unclassified() -> None:
    out = await run_activity(raising(Hold(f"x {SECRET}")))
    assert out == Outcome(kind="hold", code="unclassified")


async def test_quarantine_is_a_normal_result_with_reason_and_stage() -> None:
    out = await run_activity(raising(Quarantine("collection_purging", "intake")))
    assert out == Outcome(kind="quarantine", code="collection_purging", stage="intake")


async def test_a_quarantine_reason_or_stage_outside_the_list_becomes_unclassified() -> None:
    out = await run_activity(raising(Quarantine(SECRET, "elsewhere", SECRET)))
    assert out == Outcome(kind="quarantine", code="unclassified", stage="unclassified")


async def test_cancelled_is_re_raised_as_temporals_cancellation() -> None:
    with pytest.raises(CancelledError) as e:
        await run_activity(raising(Cancelled()))
    assert e.value.__cause__ is None


async def test_gone_ends_quietly_with_a_code() -> None:
    assert await run_activity(raising(Gone("version"))) == Outcome(kind="gone", code="version")
    assert (await run_activity(raising(Gone(SECRET)))).code == "unclassified"
    assert (await run_activity(raising(Gone()))).code == "unclassified"


async def test_interrupted_is_a_retryable_failure_with_a_fixed_message() -> None:
    with pytest.raises(ApplicationError) as e:
        await run_activity(raising(Interrupted(SECRET)))
    assert (e.value.type, e.value.non_retryable) == ("Interrupted", False)
    assert SECRET not in str(e.value)


@pytest.mark.parametrize("exc", [ValueError(SECRET), RuntimeError(SECRET), KeyError(SECRET)])
async def test_any_other_error_is_unclassified_and_leaks_nothing(exc: Exception) -> None:
    with pytest.raises(ApplicationError) as e:
        await run_activity(raising(exc))
    err = e.value
    assert (err.type, err.non_retryable) == ("Unclassified", False)
    assert not err.details, "no details (IWS-6)"
    assert err.__cause__ is None and err.__suppress_context__, "no chaining (IWS-6)"
    assert SECRET not in str(err) and SECRET not in repr(err)


async def test_a_task_cancellation_is_not_swallowed() -> None:
    with pytest.raises(asyncio.CancelledError):
        await run_activity(raising(asyncio.CancelledError()))


# The mapping of each engine result (LLD 4.2a, 7.2), on the engine's real model classes.


def test_admitted_and_wait() -> None:
    assert admitted(Admitted(True)) == Outcome(kind="ok")
    assert admitted(Admitted(False, 45)) == Outcome(kind="wait", seconds=45)


def test_state_carries_codes_and_counts_only() -> None:
    s = VersionState(uuid4(), "parsing", None, "admission", 3, True)
    assert state_of(s) == Outcome(
        kind="ok",
        code="parsing",
        stage="admission",
        counts={"role_version": 3, "has_collection": 1, "tombstoned": 0},
    )
    t = state_of(VersionState(uuid4(), "indexed", "deleted", None, 1, False))
    assert (t.stage, t.counts["tombstoned"], t.counts["has_collection"]) == ("", 1, 0)


def test_placement_carries_no_id() -> None:
    p = CollectionPlacement(uuid4(), "phys", "shard", 2, True)
    out = placed(p)
    assert out.counts == {"index_generation": 2, "stored_now": 1}
    assert not out.code and not out.stage


def test_hold_and_release() -> None:
    assert hold_recorded(HoldRecorded("unclassified", True, True)) == Outcome(
        kind="ok", code="unclassified", counts={"set": 1, "alert": 1}
    )
    assert hold_released(HoldReleased(False)).counts == {"released": 0}


def test_quarantine_result_is_a_quarantine_outcome_also_when_repeated() -> None:
    q = Quarantined("embed_failure", "platform", "embed", "retry_exhausted", 2, True)
    assert quarantined_outcome(q) == Outcome(
        kind="quarantine",
        code="embed_failure",
        stage="embed",
        counts={"failure_count": 2, "already": 1},
    )


def test_supersede_and_reindex() -> None:
    assert superseded(Superseded(4, 4, False)).counts == {
        "points_removed": 4,
        "rows_removed": 4,
        "already": 0,
    }
    assert reindex_plan(ReindexPlan(True, 2, True)).counts == {
        "keep_ir": 1,
        "attempt": 2,
        "moved": 1,
    }


@pytest.mark.parametrize(
    ("decision", "expected"),
    [
        (EraseDecision("proceed"), Outcome(kind="ok", code="proceed")),
        (EraseDecision("abandon"), Outcome(kind="gone", code="abandoned")),
        (EraseDecision("wait", seconds=600), Outcome(kind="wait", seconds=600)),
        (
            EraseDecision("wait", seconds=900, code="tenant_soak"),
            Outcome(kind="wait", code="tenant_soak", seconds=900),
        ),
        (EraseDecision("wait", seconds=60, code=SECRET), Outcome(kind="wait", seconds=60)),
        (EraseDecision("refuse", code="iam_denied"), Outcome(kind="refuse", code="iam_denied")),
        (EraseDecision("refuse", code=SECRET), Outcome(kind="refuse", code="unclassified")),
        (EraseDecision("refuse"), Outcome(kind="refuse", code="unclassified")),
        (EraseDecision("purge-now"), Outcome(kind="refuse", code="unclassified")),
    ],
)
def test_the_erase_gate_fails_closed(decision: EraseDecision, expected: Outcome) -> None:
    assert erase_decision(decision) == expected


async def test_a_malformed_id_is_caught_by_the_guard() -> None:
    """The wrapper turns ids into UUIDs inside the guard, so a bad one is an ``Unclassified``."""

    async def never_called(*args: object) -> Admitted:
        raise AssertionError("the id is refused before the call")

    with pytest.raises(ApplicationError) as e:
        await ControlActivities._run(never_called, admitted, ("not-a-uuid", "x"))
    assert e.value.type == "Unclassified" and "not-a-uuid" not in str(e.value)
