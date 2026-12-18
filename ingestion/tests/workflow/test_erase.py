"""W6.1: every branch of ``EraseScopeWorkflow`` (LLD 6.3, 8.5, IWE-1 to IWE-3).

Scripted activity results, under LI-15 and LLD 17.1a: the time-skipping server stands in for what
no real system gives on demand (IAM answering ``wait`` twice, a hold that never ends, a count that
stays above zero). These tests prove the workflow's branching, order and timers, not the engine.
Real-engine twin: ``tests/integration/test_erase_real_engine.py``. The one cancel that is not
scripted is real: the target is a real sleeping workflow and ``await_closed`` is the real one.
"""

from __future__ import annotations

import uuid

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError, CancelledError

from llm_ingestion_workers.types import OpenWorkIds, Outcome
from llm_ingestion_workers.workflows import names

from .cancel_probe import Sleeper
from .erase_support import (
    CLOSED,
    LEFT,
    OPEN,
    PROCEED,
    TARGET,
    TENANT,
    ZERO,
    EraseScript,
    erase_input,
    erase_workers,
    run,
    start,
)
from .support import time_skipping

DELETES = ["read_placement", "delete_points", "delete_rows"]
CLEAN_DOCUMENT = [
    "erase_should_proceed", "list_open_work", "fence_and_hide", *DELETES, "verify",
    "list_open_work", "verify", "ledger_and_publish",
]  # fmt: skip
NOT_BUILT = {"delete_objects", "delete_caches"}


async def test_a_clean_document_erase_runs_the_steps_in_order_and_verifies_twice() -> None:
    async with time_skipping() as env:
        s = EraseScript()
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names() == CLEAN_DOCUMENT
    assert not NOT_BUILT & set(s.names()), "the engine has no such step; none is invented"
    ledger = next(a for n, a in s.calls if n == "ledger_and_publish")
    assert ledger == (TENANT, TARGET, "document_version", 0, 0, "trace")


async def test_a_tender_erase_runs_no_fence() -> None:
    async with time_skipping() as env:
        s = EraseScript()
        assert await run(env.client, s, erase_input("tender")) == names.END_ERASED
    assert s.names() == [n for n in CLEAN_DOCUMENT if n != "fence_and_hide"]


async def test_an_id_that_is_not_the_inputs_is_refused_before_anything_runs() -> None:
    """IWE-2."""
    async with time_skipping() as env:
        s = EraseScript()
        out = await run(env.client, s, erase_input(), id_=f"erase:document_version:{uuid.uuid4()}")
    assert out == names.END_REFUSED and s.names() == []


async def test_the_tenant_scope_is_refused_with_nothing_deleted() -> None:
    """The tenant erase is not built in the engine: no soak, no IAM wait, no quiescence loop."""
    async with time_skipping() as env:
        s = EraseScript()
        assert await run(env.client, s, erase_input("tenant", TENANT)) == names.END_REFUSED
    assert s.names() == []


@pytest.mark.parametrize(
    ("answer", "end"),
    [
        (Outcome(kind="refuse", code="abandon"), names.END_ABANDONED),
        (Outcome(kind="gone"), names.END_ABANDONED),
        (Outcome(kind="refuse", code="iam_error"), names.END_REFUSED),
        (Outcome(kind="quarantine", code="stage_failure"), names.END_REFUSED),
        (Outcome(kind="hold", code="rg_unavailable"), names.END_HELD),
        (Outcome(kind="ok", code="something_new"), names.END_REFUSED),
        (ApplicationError("boom", type="Transient"), names.END_REFUSED),  # an error is no proceed
    ],
    ids=["abandon", "gone", "refuse", "quarantine", "hold", "unknown", "error"],
)
async def test_the_gate_fails_closed_and_nothing_is_deleted(answer: Outcome, end: str) -> None:
    """IWE-1."""
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[answer])
        assert await run(env.client, s, erase_input()) == end
    assert set(s.names()) == {"erase_should_proceed"}


async def test_a_second_wait_is_a_refusal() -> None:
    """IWE-1: IAM still knows the tenant after its cache expired."""
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[Outcome(kind="wait", seconds=600)])
        assert await run(env.client, s, erase_input()) == names.END_REFUSED
    assert s.names() == ["erase_should_proceed", "erase_should_proceed"]


async def test_a_first_wait_sleeps_and_asks_again() -> None:
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[Outcome(kind="wait", seconds=600), PROCEED])
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names()[:3] == ["erase_should_proceed", "erase_should_proceed", "list_open_work"]


async def test_the_gate_is_asked_again_before_every_destructive_pass() -> None:
    """IWE-3: a first verify with points left is a second pass, and the gate asks again."""
    async with time_skipping() as env:
        s = EraseScript(verify=[LEFT, ZERO])
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("erase_should_proceed") == 2
    assert s.names().count("delete_points") == 2


async def test_a_gate_that_turns_to_no_in_the_second_pass_stops_the_deletes() -> None:
    async with time_skipping() as env:
        s = EraseScript(verify=[LEFT], erase_should_proceed=[PROCEED, Outcome(kind="refuse")])
        assert await run(env.client, s, erase_input()) == names.END_REFUSED
    assert s.names().count("delete_points") == 1 and "ledger_and_publish" not in s.names()


@pytest.mark.parametrize(
    "left", [Outcome(kind="ok", counts={"points": 0, "rows": 3}), Outcome(kind="ok")]
)
async def test_rows_left_or_a_count_that_is_missing_is_a_retry_never_a_close(left: Outcome) -> None:
    async with time_skipping() as env:
        s = EraseScript(verify=[left, ZERO])
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("delete_rows") == 2


async def test_the_second_verify_finding_something_starts_another_pass() -> None:
    async with time_skipping() as env:
        s = EraseScript(verify=[ZERO, LEFT, ZERO, ZERO])
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("delete_points") == 2
    assert s.names().count("verify") == 4


async def test_work_that_opens_between_the_verifies_is_closed_and_verified_again() -> None:
    """LLD 6.3: ``list_open_work`` after the first clean verify; ids found mean another pass."""
    sleeper = f"ingest:{uuid.uuid4()}:0"
    async with time_skipping() as env:
        s = EraseScript(
            list_open_work=[OpenWorkIds(), OpenWorkIds(cancel_ids=(sleeper,)), OpenWorkIds()]
        )
        async with erase_workers(env.client, s, real_await=True):
            target = await env.client.start_workflow(
                Sleeper.run, 10**7, id=sleeper, task_queue="llm-ingestion-erase"
            )
            assert await (await start(env.client, erase_input())).result() == names.END_ERASED
            with pytest.raises(WorkflowFailureError) as e:
                await target.result()
            assert isinstance(e.value.cause, CancelledError)
    assert s.names().count("verify") == 3 and s.names().count("delete_points") == 2


async def test_open_ingest_work_is_cancelled_and_awaited_before_the_fence() -> None:
    """IWC-6: nothing is fenced or erased before every id is closed. The cancel and the
    ``await_closed`` are real; the target is a real sleeping workflow."""
    sleeper = f"ingest:{uuid.uuid4()}:0"
    async with time_skipping() as env:
        s = EraseScript(list_open_work=[OpenWorkIds(cancel_ids=(sleeper,)), OpenWorkIds()])
        async with erase_workers(env.client, s, real_await=True):
            target = await env.client.start_workflow(
                Sleeper.run, 10**7, id=sleeper, task_queue="llm-ingestion-erase"
            )
            assert await (await start(env.client, erase_input())).result() == names.END_ERASED
            with pytest.raises(WorkflowFailureError) as e:
                await target.result()
            assert isinstance(e.value.cause, CancelledError), "IWC-4"
    assert s.names()[:3] == ["erase_should_proceed", "list_open_work", "fence_and_hide"]
    assert "await_closed" not in s.names(), "the real one answered, not the script"


async def test_an_open_erase_is_waited_for_and_never_cancelled() -> None:
    """ING ID-33. Scripted: no scope the engine serves lists an erase to wait for."""
    async with time_skipping() as env:
        s = EraseScript(
            list_open_work=[OpenWorkIds(wait_ids=("erase:tender:x",)), OpenWorkIds()],
            await_closed=[OPEN, CLOSED],
        )
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("await_closed") == 2
    assert s.names().index("await_closed") < s.names().index("fence_and_hide")


async def test_a_failed_wait_lookup_is_not_closed() -> None:
    async with time_skipping() as env:
        s = EraseScript(
            list_open_work=[OpenWorkIds(wait_ids=("erase:tender:x",)), OpenWorkIds()],
            await_closed=[ApplicationError("no", type="Transient", non_retryable=True), CLOSED],
        )
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("await_closed") == 2


# ---- an erase never quarantines: holds, errors, timeouts and odd answers wait and retry --------


@pytest.mark.parametrize(
    "bad",
    [
        Outcome(kind="hold", code="rg_unavailable"),
        Outcome(kind="hold", code="never_heard_of_it"),
        Outcome(kind="quarantine", code="stage_failure", stage="x"),
        Outcome(kind="gone"),
        Outcome(kind="refuse", code="x"),
        ApplicationError("boom", type="Transient"),
    ],
    ids=["hold", "unknown_hold", "quarantine", "gone", "refuse", "error_on_every_attempt"],
)
@pytest.mark.parametrize("step", ["read_placement", "delete_points", "delete_rows", "verify"])
async def test_a_step_that_does_not_answer_ok_waits_and_retries_never_quarantines(
    step: str, bad: Outcome | Exception
) -> None:
    ok = ZERO if step == "verify" else Outcome(kind="ok")
    async with time_skipping() as env:
        s = EraseScript(**{step: [bad, bad, bad, ok]})
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert "quarantine_version" not in s.names() and "record_hold" not in s.names()
    assert s.names().count(step) >= 4


async def test_ledger_and_publish_waits_and_retries_too() -> None:
    async with time_skipping() as env:
        s = EraseScript(
            ledger_and_publish=[Outcome(kind="hold", code="unclassified"), Outcome(kind="ok")]
        )
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("ledger_and_publish") == 2


async def test_a_step_that_times_out_on_every_attempt_is_a_wait_not_a_quarantine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The timeout is set to 1 s so that the attempts end at once (as the ingest test does)."""
    from llm_ingestion_workers import tuning

    from .support import Sleep

    monkeypatch.setitem(
        tuning.ACTIVITY_POLICIES, "delete_points", tuning.ActivityPolicy(1, None, 3, 2, False)
    )
    async with time_skipping() as env:
        s = EraseScript(delete_points=[Sleep(), Sleep(), Sleep(), Outcome(kind="ok")])
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("delete_points") == 4 and "quarantine_version" not in s.names()


async def test_a_cancelled_erase_ends_cancelled_and_does_nothing_more() -> None:
    """IWC-9: the ledger intent stays open (AL-8 pages); nothing runs after the cancel."""
    async with time_skipping() as env:
        s = EraseScript(delete_points=[Outcome(kind="hold", code="qdrant_unavailable")])
        async with erase_workers(env.client, s):
            h = await start(env.client, erase_input())
            while s.names().count("delete_points") < 3:
                await env.sleep(60)
            await h.cancel()
            with pytest.raises(WorkflowFailureError) as e:
                await h.result()
            assert isinstance(e.value.cause, CancelledError)
    assert "ledger_and_publish" not in s.names() and "quarantine_version" not in s.names()


async def test_a_long_hold_continues_as_new_and_goes_on_from_the_gate() -> None:
    """The history stays bounded however long a delete is held. Scripted: no real hold lasts days."""
    async with time_skipping() as env:
        hold = Outcome(kind="hold", code="qdrant_unavailable")
        s = EraseScript(delete_points=[*([hold] * 1200), Outcome(kind="ok")])
        async with erase_workers(env.client, s):
            h = await start(env.client, erase_input())
            assert await h.result() == names.END_ERASED
            last = (
                await env.client.get_workflow_handle(
                    h.id, run_id=h.first_execution_run_id
                ).fetch_history()
            ).events[-1]
    assert last.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
    assert s.names().count("erase_should_proceed") >= 2, "the next run asks the gate again"
