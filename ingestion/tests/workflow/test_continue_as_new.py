"""W5.6: continue-as-new only when Temporal suggests it, only inside a hold wait (LLD 5.7, LI-4).

Scripted activity results, under LI-15 and LLD 17.1a: no real system holds a version for 30 days.
This proves the workflow's timers and the hand-over of the ``Continuation``. Real-engine twin:
none can exist for a 30-day hold. A real hold (without a continue-as-new) is
``test_ingest_real_engine.py::test_a_held_version_is_recorded_waited_and_quarantined_at_the_liveness_bound``.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio.api.enums.v1 import EventType
from temporalio.worker import Replayer

from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import Outcome
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.ingest import CONTINUATION_MEMO, IngestVersionWorkflow
from tests.replay.recorder import record_history

from .support import INPUT, MINE, OK, Script, time_skipping, workers

DAYS = 30
FROZEN = Outcome(kind="hold", code="collection_frozen")  # exempt: it waits, never quarantines


async def test_a_30_day_hold_continues_as_new_and_replays() -> None:
    async with time_skipping() as env:
        # ~1800 s a wake on average at the 3,600 s cap: 1800 wakes is a little over 30 days.
        s = Script(version_state=[MINE], resolve_collection=[*([FROZEN] * 1800), OK])
        started = await env.get_current_time()
        async with workers(env.client, s, [IngestVersionWorkflow]):
            handle = await env.client.start_workflow(
                IngestVersionWorkflow.run,
                INPUT,
                id="ingest:30-day-hold:0",
                task_queue=INGEST_QUEUE,
                execution_timeout=timedelta(days=365),
            )
            assert await handle.result() == names.END_RESOLVED
        elapsed = await env.get_current_time() - started
        assert elapsed >= timedelta(days=DAYS)

        # follow the chain of runs: each ends with a continue-as-new naming the next
        runs = []
        run_id: str | None = handle.first_execution_run_id
        while run_id:
            history = await env.client.get_workflow_handle(handle.id, run_id=run_id).fetch_history()
            runs.append(history)
            last_event = history.events[-1]
            run_id = (
                last_event.workflow_execution_continued_as_new_event_attributes.new_execution_run_id
                if last_event.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
                else None
            )
        assert len(runs) >= 2, "no continue-as-new happened"
        quiet = {
            EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
        }
        for h in runs[:-1]:
            types = [e.event_type for e in h.events]
            # only inside a hold wait: after the last timer, nothing but the hand-over (never mid-step)
            cut = max(i for i, t in enumerate(types) if t == EventType.EVENT_TYPE_TIMER_FIRED)
            assert set(types[cut + 1 :]) <= quiet
            assert types[-1] == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
        # the Continuation travels in the memo and holds integers and a step name only
        started_event = runs[1].events[0].workflow_execution_started_event_attributes
        assert CONTINUATION_MEMO in started_event.memo.fields
        # only one release_hold: the hold is one hold across the runs
        assert s.names().count("record_hold") == 1
        assert s.names().count("release_hold") == 1

        # scripted: named so (LI-15). The first run ends in a continue-as-new, the last one in the
        # release; together they are the hand-over. The middle runs add size, not coverage.
        record_history(runs[0], "scripted_ingest_received_hold_30d_first")
        record_history(runs[-1], "scripted_ingest_received_hold_30d_last")

        replayer = Replayer(workflows=[IngestVersionWorkflow])
        for history in runs:
            await replayer.replay_workflow(history)
