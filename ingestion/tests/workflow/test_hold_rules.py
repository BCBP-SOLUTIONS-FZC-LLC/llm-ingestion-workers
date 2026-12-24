"""W5.1: one time-skipping test per hold rule of LLD 8.1 and 8.2 (IWH-1 to IWH-9).

Scripted activity results, under LI-15 and LLD 17.1a: no real system holds a version for a day or
answers every hold code on demand. These prove the workflow's timers and branches. The real stuck
version, proven once on the real engine, is ``tests/integration/test_ingest_real_engine.py::
test_a_held_version_is_recorded_waited_and_quarantined_at_the_liveness_bound`` (R&G is a closed
port, so the engine's real answer is ``rg_unavailable``); every test here names it as its twin
for the liveness rule. Rules already covered next door: IWH-2, IWH-5, IWH-6, IWH-8 in
``test_ingest_branches.py`` and the 30-day hold in ``test_continue_as_new.py``; IWH-9 in
``tests/contract/test_tuning_contract.py``.
"""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.testing import WorkflowEnvironment

from llm_ingestion_workers.errors import HOLD_REASONS
from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.tuning import HOLD_BACKOFF_BASE_SECONDS, HOLD_BACKOFF_CAP_SECONDS
from llm_ingestion_workers.types import Outcome
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow

from .support import INPUT, MINE, OK, Script, time_skipping, workers

# LLD 8.2, spelled out here on purpose: a code that moves in or out of this set is a decision.
EXEMPT = {"collection_frozen", "key_access_denied", "tenant_collection_unresolved", "admission"}


def hold(code: str) -> Outcome:
    return Outcome(kind="hold", code=code)


async def start(env: WorkflowEnvironment, script: Script) -> tuple[str, list[float], float]:
    """Run to the end: the end, the timer lengths (seconds) of the first run, the seconds elapsed.

    A long hold continues as new, so the timers of the first run are not all of them; the elapsed
    time of the environment's clock is.
    """
    client = env.client
    async with workers(client, script, [IngestVersionWorkflow]):
        h = await client.start_workflow(
            IngestVersionWorkflow.run,
            INPUT,
            id=f"ingest:{uuid.uuid4()}:0",
            task_queue=INGEST_QUEUE,
            execution_timeout=timedelta(days=365),
        )
        end = await h.result()
        events = (await h.fetch_history()).events
    timers = [
        e.timer_started_event_attributes.start_to_fire_timeout
        for e in events
        if e.event_type == EventType.EVENT_TYPE_TIMER_STARTED
    ]
    first = await client.get_workflow_handle(h.id, run_id=h.first_execution_run_id).describe()
    last = await client.get_workflow_handle(h.id).describe()
    assert first.start_time and last.close_time
    elapsed = (last.close_time - first.start_time).total_seconds()
    return end, [t.seconds + t.nanos / 1e9 for t in timers], elapsed


async def test_iwh_1_the_wait_is_full_jitter_below_a_ceiling_that_doubles_to_the_cap() -> None:
    """Each wait is a draw between 0 and ``min(cap, base * 2^n)``: never above, and not all equal."""
    wakes = 14  # the ceiling reaches the cap at the 8th wake (30 * 2^7 = 3,840 s)
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE], resolve_collection=[*([hold("rg_unavailable")] * wakes), OK]
        )
        end, waits, _ = await start(env, s)
    assert end == names.END_RESOLVED and len(waits) == wakes
    ceilings = [
        min(HOLD_BACKOFF_CAP_SECONDS, HOLD_BACKOFF_BASE_SECONDS * 2**n) for n in range(wakes)
    ]
    assert all(0 <= w <= c + 0.001 for w, c in zip(waits, ceilings, strict=True)), (waits, ceilings)
    assert any(w < c - 0.001 for w, c in zip(waits, ceilings, strict=True)), (
        "jitter: not at ceiling"
    )
    assert len({round(w, 3) for w in waits}) > wakes // 2, "the draws differ"
    assert max(ceilings) == HOLD_BACKOFF_CAP_SECONDS


async def test_iwh_1_two_runs_do_not_wake_together() -> None:
    """Held workflows must not retry together after a recovery: two runs draw different waits."""
    async with time_skipping() as env:
        a = Script(version_state=[MINE], resolve_collection=[*([hold("rg_unavailable")] * 6), OK])
        b = Script(version_state=[MINE], resolve_collection=[*([hold("rg_unavailable")] * 6), OK])
        _, first, _ = await start(env, a)
        _, second, _ = await start(env, b)
    assert first != second


@pytest.mark.parametrize("code", sorted(HOLD_REASONS))
async def test_iwh_3_iwh_4_iwh_7_every_hold_code_has_its_exemption(code: str) -> None:
    """The 17 codes of the closed list: exempt ones wait and alert, the rest are quarantined.

    Twin on the real engine for the liveness rule: the real ``rg_unavailable`` run named in the
    module docstring. ``dependency_paused`` is a code like any other here (IWH-7).
    """
    async with time_skipping() as env:
        # 130 wakes of about 30 minutes each is well past the 24 h liveness bound
        s = Script(version_state=[MINE], resolve_collection=[*([hold(code)] * 130), OK])
        end, _, _ = await start(env, s)
    recorded = [a[2] for n, a in s.calls if n == "record_hold"]
    assert recorded == [code], "recorded once, at the first wake"
    if code in EXEMPT:
        assert end == names.END_RESOLVED
        assert "quarantine_version" not in s.names()
        assert s.names().count("release_hold") == 1
    else:
        assert end == names.END_QUARANTINED
        q = next(a for n, a in s.calls if n == "quarantine_version")
        assert q[2:5] == ("stage_failure", "intake", "hold_timeout")
        assert "release_hold" not in s.names()


def test_the_closed_list_has_the_17_codes_of_lld_8_2() -> None:
    assert len(HOLD_REASONS) == 17 and EXEMPT <= HOLD_REASONS


async def test_iwh_4_an_exempt_hold_is_not_cut_at_the_liveness_bound_by_a_long_run() -> None:
    """A hold well past ten bounds (about 12 days) still waits; it ends only when it is released."""
    async with time_skipping() as env:
        s = Script(
            version_state=[MINE], resolve_collection=[*([hold("key_access_denied")] * 600), OK]
        )
        end, _, elapsed = await start(env, s)
    assert end == names.END_RESOLVED
    assert elapsed > 10 * 86_400
    assert "quarantine_version" not in s.names()


async def test_an_unknown_hold_code_is_recorded_as_unclassified_and_is_not_exempt() -> None:
    """LLD 8.2: a code the workers do not know is non-exempt and alerts (as ``unclassified``).

    There is no code ``hold_unknown_code``: the wait is counted under the one code that alerts at
    once, ``unclassified`` (LLD 8.2). The real wrappers already close the list, so this is the
    second guard.
    """
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[hold("a_code_nobody_knows")])
        end, _, _ = await start(env, s)
    assert end == names.END_QUARANTINED
    assert [a[2] for n, a in s.calls if n == "record_hold"] == ["unclassified"]
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("stage_failure", "intake", "hold_timeout")


async def test_iwh_3_the_liveness_bound_is_a_day_of_hold_not_of_the_workflow() -> None:
    """The bound counts from the first hold: a hold shorter than a day is still waiting."""
    async with time_skipping() as env:
        s = Script(version_state=[MINE], resolve_collection=[hold("rg_unavailable")])
        end, _, elapsed = await start(env, s)
    assert end == names.END_QUARANTINED
    # cut at the first wake past 24 h; a wake is at most the cap (one hour) long
    assert 86_400 < elapsed <= 86_400 + HOLD_BACKOFF_CAP_SECONDS + 60
