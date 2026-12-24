"""W2.3, W3.1, W4.1, W5.5: the steps after ``resolve_collection`` in ``IngestVersionWorkflow`` (LLD 6.1).

Scripted activity results, under LI-15 and LLD 17.1a: the time-skipping server stands in for the
waits and the timeouts that no real run gives on demand. These tests prove order, hand-over (the
IR key from ``parse`` to ``chunk``), the hold loop on the new steps, the timeout quarantines and the
one budget of ``parse``; they prove nothing about the engine. Real-engine twin:
``tests/integration/test_ingest_pipeline_real_engine.py``.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.client import Client

from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import Outcome
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from llm_ingestion_workers.workflows.stepper import CONTINUATION_MEMO

from .cancel_probe import Sleeper
from .full_probe import StoreOrder
from .support import INPUT, OK, PARSING, RECEIVED, TENANT, VERSION, Script, Sleep, time_skipping
from .support import workers as support_workers

IR = f"{TENANT}/ingestion/{VERSION}/ir/{'a' * 64}.json"
SET = f"{TENANT}/ingestion/{VERSION}/chunks/{'b' * 64}.json"
PARSED = Outcome(kind="ok", ref=IR, counts={"pages": 3, "pages_needs_review": 0})
CHUNKED = Outcome(kind="ok", ref=SET, counts={"chunks": 12})
HEAD = ["version_state", "admit_version", "resolve_collection"]


def hold(code: str) -> Outcome:
    return Outcome(kind="hold", code=code)


async def run(client: Client, script: Script, workflow: type = IngestVersionWorkflow) -> str:
    async with support_workers(client, script, [workflow, Sleeper]):
        return str(
            await client.execute_workflow(
                workflow.run,  # type: ignore[attr-defined]
                INPUT,
                id=f"ingest:{uuid.uuid4()}:0",
                task_queue=INGEST_QUEUE,
                execution_timeout=timedelta(days=365),
            )
        )


async def test_a_parsing_version_is_parsed_and_chunked_and_the_run_ends_before_enrich() -> None:
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[PARSED], chunk=[CHUNKED])
        assert await run(env.client, s) == names.END_CHUNKED
    assert s.names() == [*HEAD, "parse", "chunk"], "no intake_checks, no enrich, no embed_store"
    assert s.calls[3][1] == (TENANT, VERSION, "trace"), "parse: ids and the trace id"
    assert s.calls[4][1] == (TENANT, VERSION, IR, "trace"), "chunk is handed the IR's key"


async def test_a_received_version_stops_before_intake_checks_and_asks_for_no_parse() -> None:
    """S-02 (`received` to `parsing`) is ``intake_checks``'s, which is not built: ``parse`` would
    refuse the version, so the run ends ``resolved`` where it always did."""
    async with time_skipping() as env:
        s = Script(version_state=[RECEIVED])
        assert await run(env.client, s) == names.END_RESOLVED
    assert s.names() == HEAD


async def test_a_quarantine_from_parse_ends_the_run_and_chunk_is_not_asked() -> None:
    q = Outcome(kind="quarantine", code="stage_failure", stage="parse")
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[q])
        assert await run(env.client, s) == names.END_QUARANTINED
    assert s.names() == [*HEAD, "parse"], "the engine wrote it: no second quarantine"


async def test_a_quarantine_from_chunk_ends_the_run() -> None:
    q = Outcome(kind="quarantine", code="empty_extraction", stage="chunk")
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[PARSED], chunk=[q])
        assert await run(env.client, s) == names.END_QUARANTINED
    assert "quarantine_version" not in s.names()


async def test_a_version_purged_during_parse_ends_quietly() -> None:
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[Outcome(kind="gone", code="version")])
        assert await run(env.client, s) == names.END_GONE
    assert s.names() == [*HEAD, "parse"]


async def test_a_parse_hold_is_recorded_waited_released_and_parse_asked_again() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[PARSING], parse=[hold("ocr_unavailable"), PARSED], chunk=[CHUNKED]
        )
        assert await run(env.client, s) == names.END_CHUNKED
    assert s.names() == [
        *HEAD, "parse", "record_hold", "version_state", "parse", "release_hold", "chunk",
    ]  # fmt: skip
    assert [a[2] for n, a in s.calls if n == "record_hold"] == ["ocr_unavailable"]


async def test_a_refused_key_credential_waits_exempt_and_is_never_quarantined() -> None:
    """IOQ-16: ``key_access_denied`` never reaches the liveness bound, however long it lasts."""
    denied = hold("key_access_denied")
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[*([denied] * 120), PARSED], chunk=[CHUNKED])
        assert await run(env.client, s) == names.END_CHUNKED
    assert "quarantine_version" not in s.names()


async def test_a_hold_that_outlives_the_bound_in_parse_or_chunk_is_quarantined_with_its_stage() -> (
    None
):
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[hold("ocr_unavailable")])
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("stage_failure", "parse", "hold_timeout")
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[PARSED], chunk=[hold("profile_unavailable")])
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("stage_failure", "chunk", "hold_timeout")


async def test_a_long_hold_in_chunk_continues_as_new_and_carries_the_irs_key() -> None:
    """LI-4: a continue-as-new inside a hold on ``chunk`` resumes at ``chunk`` and must still know
    the key ``parse`` wrote, or the retry would have nothing to chunk."""
    frozen = hold("collection_frozen")  # exempt: it waits for as long as it is told
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[PARSED], chunk=[*([frozen] * 1200), CHUNKED])
        async with support_workers(env.client, s, [IngestVersionWorkflow]):
            h = await env.client.start_workflow(
                IngestVersionWorkflow.run, INPUT, id="ingest:chunk-can:0", task_queue=INGEST_QUEUE
            )
            assert await h.result() == names.END_CHUNKED
            first = env.client.get_workflow_handle(h.id, run_id=h.first_execution_run_id)
            history = await first.fetch_history()
    assert history.events[-1].event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
    memo = history.events[0].workflow_execution_started_event_attributes.memo.fields
    assert CONTINUATION_MEMO not in memo, "the first run has none; the next one is handed it"
    chunk_args = [a for n, a in s.calls if n == "chunk"]
    assert len(chunk_args) == 1201 and all(a[2] == IR for a in chunk_args)
    assert s.names().count("parse") == 1, "the next run did not parse again"


async def test_parse_is_quarantined_as_a_timeout_when_every_attempt_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """IWH-5. The 7,200 s attempt is cut to 1 s so the attempts end at once (real seconds)."""
    from llm_ingestion_workers import tuning

    monkeypatch.setitem(
        tuning.ACTIVITY_POLICIES, "parse", tuning.ActivityPolicy(1, None, 3, 2, True)
    )
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[Sleep()])
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("parse_timeout", "parse", "stage_timeout")
    assert "record_hold" not in s.names()


async def test_one_budget_covers_every_attempt_of_parse(monkeypatch: pytest.MonkeyPatch) -> None:
    """IWA-10: three attempts of 3 s inside one budget of 5 s: the budget ends the second, no third.

    The numbers are cut from 7,200 s, 3 attempts and 9,000 s (real seconds); the rule is the same.
    """
    from llm_ingestion_workers import tuning
    from llm_ingestion_workers.workflows import steps

    monkeypatch.setitem(
        tuning.ACTIVITY_POLICIES, "parse", tuning.ActivityPolicy(3, None, 3, 1, True)
    )
    monkeypatch.setattr(steps, "PARSE_SCHEDULE_TO_CLOSE_SECONDS", 5)
    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[Sleep()])
        assert await run(env.client, s) == names.END_QUARANTINED
    q = next(a for n, a in s.calls if n == "quarantine_version")
    assert q[2:5] == ("parse_timeout", "parse", "stage_timeout")
    assert s.names().count("parse") == 2, "a third attempt would have been past the budget"


async def test_a_cancel_that_arrives_while_the_run_holds_in_parse_writes_nothing() -> None:
    """IWC-2 on the new step: the canceller owns the next state."""
    from temporalio.client import WorkflowFailureError
    from temporalio.exceptions import CancelledError

    async with time_skipping() as env:
        s = Script(version_state=[PARSING], parse=[hold("collection_frozen")])
        async with support_workers(env.client, s, [IngestVersionWorkflow]):
            h = await env.client.start_workflow(
                IngestVersionWorkflow.run,
                INPUT,
                id="ingest:cancel-parse:0",
                task_queue=INGEST_QUEUE,
            )
            while "record_hold" not in s.names():
                await asyncio.sleep(0.05)
            await h.cancel()
            with pytest.raises(WorkflowFailureError) as e:
                await h.result()
            assert isinstance(e.value.cause, CancelledError)
    assert "quarantine_version" not in s.names() and "release_hold" not in s.names()


# ---- the code after enrich, under LI-15: enrich does not exist in the engine -------------------


async def test_embed_store_hands_back_the_lower_versions_to_cancel_then_supersede() -> None:
    """The code after ``embed_store`` (EA-7). Scripted, no real twin: it needs ``enrich``."""
    lower = f"ingest:{uuid.uuid4()}:0"
    stored = Outcome(kind="ok", counts={"chunks": 12, "committed": 1}, ids=(lower,))
    async with time_skipping() as env:
        s = Script(
            parse=[PARSED], chunk=[CHUNKED], embed_store=[stored],
            await_closed=[Outcome(kind="ok", code="closed")],
        )  # fmt: skip
        async with support_workers(env.client, s, [StoreOrder, Sleeper]):
            await env.client.start_workflow(Sleeper.run, 10**7, id=lower, task_queue=INGEST_QUEUE)
            got = await env.client.execute_workflow(
                StoreOrder.run, INPUT, id="ingest:full:0", task_queue=INGEST_QUEUE
            )
    assert got == names.END_INDEXED
    assert s.names() == ["parse", "chunk", "embed_store", "await_closed", "supersede_after_cancel"]
    assert s.calls[2][1] == (TENANT, VERSION, SET, "trace"), "embed_store is handed chunk's key"
    assert s.calls[4][1][1] == lower.split(":")[1], "the lower version, by its id"


async def test_the_unbuilt_steps_end_the_run_where_they_stand() -> None:
    """The rule in one place: the first step with no engine function ends the run, named."""
    from llm_ingestion_workers.workflows import stepper

    assert {s for s in stepper.ORDER if s not in stepper.BUILT} == set(stepper.STOPS_AT)
    assert stepper.STOPS_AT == {
        "intake_checks": names.END_RESOLVED,
        "enrich": names.END_CHUNKED,
    }
    assert OK.kind == "ok"
