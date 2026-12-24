"""W6.1: every branch of ``EraseScopeWorkflow`` (LLD 6.3, 8.5, IWE-1 to IWE-3).

Scripted activity results, under LI-15 and LLD 17.1a: the time-skipping server stands in for what
no real system gives on demand (IAM answering ``wait`` twice, a hold that never ends, a count that
stays above zero). These tests prove the workflow's branching, order and timers, not the engine.
Real-engine twin: ``tests/integration/test_erase_real_engine.py``. The one cancel that is not
scripted is real: the target is a real sleeping workflow and ``await_closed`` is the real one.
"""

from __future__ import annotations

import time
import uuid
from datetime import timedelta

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
    NONE_DELETED,
    OPEN,
    PROCEED,
    REMOVED,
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

DELETES = [
    "read_placement", "delete_points", "delete_rows", "delete_objects", "delete_caches",
]  # fmt: skip
CLEAN_DOCUMENT = [
    "erase_should_proceed", "list_open_work", "fence_and_hide", *DELETES, "verify",
    "list_open_work", "verify", "ledger_and_publish",
]  # fmt: skip


async def test_a_clean_document_erase_runs_the_steps_in_order_and_verifies_twice() -> None:
    async with time_skipping() as env:
        s = EraseScript()
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names() == CLEAN_DOCUMENT
    ledger = next(a for n, a in s.calls if n == "ledger_and_publish")
    assert ledger == (TENANT, TARGET, "document_version", 0, 0, "trace", 0, 0)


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
    "left",
    [
        Outcome(kind="ok", counts={"points": 0, "rows": 3, "objects": 0, "caches": 0}),
        Outcome(kind="ok", counts={"points": 0, "rows": 0, "objects": 4, "caches": 0}),
        Outcome(kind="ok", counts={"points": 0, "rows": 0, "objects": 0, "caches": 1}),
        Outcome(kind="ok", counts={"points": 0, "rows": 0, "objects": 0}),  # no caches count
        Outcome(kind="ok", counts={"points": 0, "rows": 0, "caches": 0}),  # no objects count
        Outcome(kind="ok"),
    ],
    ids=["rows", "objects", "caches", "caches_missing", "objects_missing", "all_missing"],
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
@pytest.mark.parametrize(
    "step",
    ["read_placement", "delete_points", "delete_rows", "delete_objects", "delete_caches", "verify"],
)
async def test_a_step_that_does_not_answer_ok_waits_and_retries_never_quarantines(
    step: str, bad: Outcome | Exception
) -> None:
    ok = ZERO if step == "verify" else NONE_DELETED.get(step, Outcome(kind="ok"))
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


# ---- the tenant scope (LLD 6.3, IWE-1 to IWE-3, Ingestion Service LLD 8.4) ---------------------
# Scripted under LI-15 and LLD 17.1a: no real system gives a three-day soak, IAM answering ``200``
# twice, or a tenant whose passes keep finding data on demand. Real-engine twin:
# ``tests/integration/test_erase_tenant_real_engine.py``.

TENANT_ID = TENANT  # a tenant erase targets its own tenant
TENANT_PASS = [
    "erase_should_proceed", "list_open_work", *DELETES, "verify", "list_open_work", "verify",
]  # fmt: skip


def tenant_input(not_before: int = 0):  # type: ignore[no-untyped-def]
    return erase_input("tenant", TENANT_ID, not_before)


async def test_a_clean_tenant_erase_saves_the_placement_first_and_needs_two_quiet_passes() -> None:
    async with time_skipping() as env:
        s = EraseScript()
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names() == ["read_placement", *TENANT_PASS, *TENANT_PASS, "ledger_and_publish"]
    assert "fence_and_hide" not in s.names(), "a tenant erase runs no fence (ING ID-33)"
    ledger = next(a for n, a in s.calls if n == "ledger_and_publish")
    assert ledger == (TENANT, TENANT_ID, "tenant", 0, 0, "trace", 0, 0)


async def test_the_placement_is_saved_before_the_soak_and_nothing_else_runs_until_it_ends() -> None:
    not_before = int(time.time()) + 3 * 86_400
    async with time_skipping() as env:
        s = EraseScript()
        async with erase_workers(env.client, s):
            h = await start(env.client, tenant_input(not_before))
            await env.sleep(3600)  # an hour in: the soak is still running
            assert s.names() == ["read_placement"], "the placement is saved, the gate not asked"
            assert await h.result() == names.END_ERASED
        assert (await env.get_current_time()).timestamp() >= not_before
    assert s.names()[:2] == ["read_placement", "erase_should_proceed"]


async def test_a_soak_that_has_ended_is_not_slept() -> None:
    async with time_skipping() as env:
        s = EraseScript()
        before = await env.get_current_time()
        assert await run(env.client, s, tenant_input(int(time.time()) - 10)) == names.END_ERASED
        assert (await env.get_current_time()) - before < timedelta(hours=1)


async def test_a_tenant_erase_cancelled_in_its_soak_deletes_nothing() -> None:
    async with time_skipping() as env:
        s = EraseScript()
        async with erase_workers(env.client, s):
            h = await start(env.client, tenant_input(int(time.time()) + 3 * 86_400))
            await env.sleep(60)
            await h.cancel()
            with pytest.raises(WorkflowFailureError) as e:
                await h.result()
            assert isinstance(e.value.cause, CancelledError)
    assert s.names() == ["read_placement"]


async def test_iam_still_knowing_the_tenant_waits_once_then_refuses_with_nothing_deleted() -> None:
    """IWE-1: ``200`` is a wait; the second ``200`` is a refusal. Only the placement was saved."""
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[Outcome(kind="wait", seconds=600)])
        assert await run(env.client, s, tenant_input()) == names.END_REFUSED
    assert s.names() == ["read_placement", "erase_should_proceed", "erase_should_proceed"]


@pytest.mark.parametrize(
    "code", ["iam_unreachable", "iam_denied", "iam_error", "iam_not_configured"]
)
async def test_a_tenant_erase_iam_cannot_confirm_is_refused_before_any_delete(code: str) -> None:
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[Outcome(kind="refuse", code=code)])
        assert await run(env.client, s, tenant_input()) == names.END_REFUSED
    assert s.names() == ["read_placement", "erase_should_proceed"]


async def test_a_tenant_that_is_no_longer_purging_is_abandoned_with_nothing_deleted() -> None:
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[Outcome(kind="refuse", code="abandon")])
        assert await run(env.client, s, tenant_input()) == names.END_ABANDONED
    assert not {"delete_points", "delete_rows", "delete_objects", "delete_caches"} & set(s.names())


async def test_a_pass_that_removed_something_is_not_quiet_and_the_gate_asks_again() -> None:
    """IWE-3 and the quiescence loop: removed, none, none is three passes and three gates."""
    async with time_skipping() as env:
        s = EraseScript(
            delete_points=[REMOVED["delete_points"], NONE_DELETED["delete_points"]],
        )
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names().count("delete_points") == 3
    assert s.names().count("erase_should_proceed") == 3


@pytest.mark.parametrize("step", ["delete_rows", "delete_objects", "delete_caches"])
async def test_every_store_counts_towards_a_quiet_pass(step: str) -> None:
    async with time_skipping() as env:
        s = EraseScript(**{step: [REMOVED[step], NONE_DELETED[step]]})
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names().count(step) == 3


async def test_a_delete_that_does_not_say_what_it_removed_is_never_a_quiet_pass() -> None:
    async with time_skipping() as env:
        s = EraseScript(delete_objects=[Outcome(kind="ok"), NONE_DELETED["delete_objects"]])
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names().count("delete_objects") == 3


async def test_work_open_at_the_start_of_a_pass_makes_it_not_quiet() -> None:
    sleeper = f"ingest:{uuid.uuid4()}:0"
    async with time_skipping() as env:
        s = EraseScript(
            list_open_work=[OpenWorkIds(cancel_ids=(sleeper,)), OpenWorkIds()],
            await_closed=[CLOSED],
        )
        async with erase_workers(env.client, s, real_await=True):
            target = await env.client.start_workflow(
                Sleeper.run, 10**7, id=sleeper, task_queue="llm-ingestion-erase"
            )
            assert await (await start(env.client, tenant_input())).result() == names.END_ERASED
            with pytest.raises(WorkflowFailureError):
                await target.result()
    assert s.names().count("delete_points") == 3, "the pass that closed work, then two quiet ones"


async def test_open_erases_are_waited_for_and_never_cancelled_in_a_tenant_erase() -> None:
    """ING ID-33: ``wait_ids`` are waited for."""
    async with time_skipping() as env:
        s = EraseScript(
            list_open_work=[OpenWorkIds(wait_ids=("erase:tender:x",)), OpenWorkIds()],
            await_closed=[OPEN, CLOSED],
        )
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names().count("await_closed") == 2


async def test_a_gate_that_turns_to_no_in_a_later_pass_stops_the_deletes() -> None:
    """IWV-7 and IWE-3: nothing deletes after a gate that says no."""
    async with time_skipping() as env:
        s = EraseScript(
            delete_points=[REMOVED["delete_points"]],
            erase_should_proceed=[PROCEED, Outcome(kind="refuse", code="iam_error")],
        )
        assert await run(env.client, s, tenant_input()) == names.END_REFUSED
    assert s.names().count("delete_points") == 1 and "ledger_and_publish" not in s.names()


async def test_the_ledger_is_never_closed_before_two_quiet_passes() -> None:
    async with time_skipping() as env:
        s = EraseScript(verify=[ZERO, LEFT, ZERO, ZERO, ZERO, ZERO])
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    last = max(i for i, n in enumerate(s.names()) if n == "verify")
    assert s.names().index("ledger_and_publish") > last


async def test_a_long_hold_in_a_tenant_erase_continues_as_new_and_goes_on_from_the_gate() -> None:
    async with time_skipping() as env:
        hold = Outcome(kind="hold", code="source_throttled")
        s = EraseScript(delete_objects=[*([hold] * 1200), NONE_DELETED["delete_objects"]])
        async with erase_workers(env.client, s):
            h = await start(env.client, tenant_input())
            assert await h.result() == names.END_ERASED
            first = env.client.get_workflow_handle(h.id, run_id=h.first_execution_run_id)
            last = (await first.fetch_history()).events[-1]
    assert last.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW


# ---- engine 0.4.0: the soak is the gate's wait; a refused tenant step asks the gate again ------

SOAK = Outcome(kind="wait", code="tenant_soak", seconds=3600)
IAM_WAIT = Outcome(kind="wait", seconds=600)


async def test_the_soaks_waits_are_never_counted_toward_the_iam_refusal() -> None:
    """Engine 0.4.0 answers ``wait(left, tenant_soak)`` until the soak is out, as often as asked."""
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[SOAK, SOAK, SOAK, IAM_WAIT, PROCEED])
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names()[:6] == ["read_placement"] + ["erase_should_proceed"] * 5


async def test_a_soak_wait_does_not_use_up_the_one_iam_wait() -> None:
    async with time_skipping() as env:
        s = EraseScript(erase_should_proceed=[SOAK, IAM_WAIT, IAM_WAIT])
        assert await run(env.client, s, tenant_input()) == names.END_REFUSED
    assert s.names() == ["read_placement"] + ["erase_should_proceed"] * 3


async def test_a_wait_with_a_code_the_workers_do_not_know_counts_as_iams() -> None:
    """The wrapper keeps only the soak's code; the workflow also counts any other as IAM's."""
    async with time_skipping() as env:
        odd = Outcome(kind="wait", code="something_new", seconds=60)
        s = EraseScript(erase_should_proceed=[odd])
        assert await run(env.client, s, tenant_input()) == names.END_REFUSED
    assert s.names() == ["read_placement"] + ["erase_should_proceed"] * 2


async def test_a_tenant_step_the_engine_refuses_asks_the_gate_and_ends_on_its_answer() -> None:
    """A ``ValueError`` of the engine (the registry no longer says purging) is the hold
    ``unclassified``; a retry never cures it, so the run asks the gate and ends abandoned."""
    gone = Outcome(kind="hold", code="unclassified")
    async with time_skipping() as env:
        s = EraseScript(
            delete_points=[gone],
            erase_should_proceed=[PROCEED, Outcome(kind="refuse", code="abandon")],
        )
        assert await run(env.client, s, tenant_input()) == names.END_ABANDONED
    assert s.names() == [
        "read_placement", "erase_should_proceed", "list_open_work", "read_placement",
        "delete_points", "erase_should_proceed",
    ]  # fmt: skip


async def test_a_tenant_step_that_clears_after_the_gate_says_proceed_goes_on() -> None:
    gone = Outcome(kind="hold", code="unclassified")
    async with time_skipping() as env:
        s = EraseScript(delete_points=[gone, NONE_DELETED["delete_points"]])
        assert await run(env.client, s, tenant_input()) == names.END_ERASED
    assert s.names().count("delete_points") >= 2


async def test_only_a_tenant_erase_asks_the_gate_in_the_middle_of_a_pass() -> None:
    gone = Outcome(kind="hold", code="unclassified")
    async with time_skipping() as env:
        s = EraseScript(delete_points=[gone, NONE_DELETED["delete_points"]])
        assert await run(env.client, s, erase_input()) == names.END_ERASED
    assert s.names().count("erase_should_proceed") == 1


async def test_a_tenant_erase_ends_when_the_regate_is_refused_too() -> None:
    gone = Outcome(kind="hold", code="unclassified")
    async with time_skipping() as env:
        s = EraseScript(
            ledger_and_publish=[gone],
            erase_should_proceed=[
                PROCEED,
                PROCEED,
                PROCEED,
                Outcome(kind="refuse", code="iam_error"),
            ],
        )
        assert await run(env.client, s, tenant_input()) == names.END_REFUSED
    # two passes (two gates), the ledger held (gate three: proceed), held again (gate four: no)
    assert (
        s.names().count("ledger_and_publish") == 2 and s.names().count("erase_should_proceed") == 4
    )
