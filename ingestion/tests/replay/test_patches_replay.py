"""W5.7: a change that adds a command replays old histories only behind a patch marker (IWV-1, IWV-3).

``changed_orders.ExtraCommand`` (no marker) fails the recorded histories in ``test_replay.py``; its
patched twin here replays them, and a new execution records the marker and replays itself.
The histories are the real recordings of ``make record-histories``; the one fresh run uses
scripted activity results under LI-15 (real twin: the recordings themselves).
"""

from __future__ import annotations

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.versioning.replay import load_histories
from tests.workflow.cancel_probe import scripted
from tests.workflow.support import INPUT, Script, time_skipping

from .patched_orders import PatchedExtraCommand
from .recorder import HISTORIES

# The two histories that end after ``version_state``, the one command the helper workflow has.
SHORT = ("ingest_gone", "ingest_not_mine")


@pytest.fixture(scope="module")
def histories() -> dict[str, WorkflowHistory]:
    return load_histories(HISTORIES)


@pytest.mark.parametrize("name", SHORT)
async def test_the_patched_change_replays_a_history_recorded_before_it(
    histories: dict[str, WorkflowHistory], name: str
) -> None:
    await Replayer(workflows=[PatchedExtraCommand]).replay_workflow(histories[name])


async def test_a_new_execution_takes_the_new_path_records_the_marker_and_replays() -> None:
    from temporalio.worker import Worker

    from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE

    async with time_skipping() as env:
        script = Script()
        async with (
            Worker(env.client, task_queue=INGEST_QUEUE, workflows=[PatchedExtraCommand]),
            Worker(
                env.client,
                task_queue=INGEST_CONTROL_QUEUE,
                activities=scripted(script, "version_state"),
            ),
        ):
            h = await env.client.start_workflow(
                PatchedExtraCommand.run, INPUT, id="patched-new", task_queue=INGEST_QUEUE
            )
            await h.result()
        history = await h.fetch_history()
    kinds = [e.event_type for e in history.events]
    assert EventType.EVENT_TYPE_MARKER_RECORDED in kinds
    assert EventType.EVENT_TYPE_TIMER_STARTED in kinds
    await Replayer(workflows=[PatchedExtraCommand]).replay_workflow(history)
