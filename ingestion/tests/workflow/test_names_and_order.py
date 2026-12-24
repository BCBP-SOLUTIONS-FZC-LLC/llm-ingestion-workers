"""W1.9: the order of commands is pinned (LLD 17.4, IWV-2); the names are in tests/unit/test_names_pinned.py.

The literals below are copies on purpose. A rename of a workflow, an activity, a queue or a search
attribute, or a change in the order of commands, fails here and must be a new name or a patch.
The order is read from the history of a run: scripted activity results (LI-15), the real order
being proven by ``tests/replay`` over histories recorded from the real engine.
"""

from __future__ import annotations

from temporalio.api.enums.v1 import EventType
from temporalio.client import Client

from llm_ingestion_workers import queues
from llm_ingestion_workers.types import Outcome
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow

from .support import INPUT, MINE, OK, Script, time_skipping, workers


async def commands(client: Client, script: Script) -> list[str]:
    """The workflow's commands in order: activity types and timers, from the run's history."""
    async with workers(client, script, [IngestVersionWorkflow]):
        h = await client.start_workflow(
            IngestVersionWorkflow.run, INPUT, id="ingest:order:0", task_queue=queues.INGEST_QUEUE
        )
        await h.result()
    out = []
    for e in (await h.fetch_history()).events:
        if e.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
            out.append(e.activity_task_scheduled_event_attributes.activity_type.name)
        elif e.event_type == EventType.EVENT_TYPE_TIMER_STARTED:
            out.append("timer")
    return out


async def test_order_of_commands_resolved() -> None:
    async with time_skipping() as env:
        got = await commands(env.client, Script(version_state=[MINE]))
    assert got == ["version_state", "admit_version", "resolve_collection"]


async def test_order_of_commands_admission_wait() -> None:
    async with time_skipping() as env:
        wait = Outcome(kind="wait", seconds=30)
        got = await commands(env.client, Script(version_state=[MINE], admit_version=[wait, OK]))
    assert got == [
        "version_state", "admit_version", "timer", "admit_version", "resolve_collection",
    ]  # fmt: skip


async def test_order_of_commands_hold_then_release() -> None:
    async with time_skipping() as env:
        hold = Outcome(kind="hold", code="rg_unavailable")
        got = await commands(
            env.client, Script(version_state=[MINE], resolve_collection=[hold, OK])
        )
    assert got == [
        "version_state", "admit_version", "resolve_collection", "record_hold", "timer",
        "version_state", "resolve_collection", "release_hold",
    ]  # fmt: skip


async def test_order_of_commands_quarantined_by_the_engine() -> None:
    async with time_skipping() as env:
        q = Outcome(kind="quarantine", code="input_contract_violation", stage="intake")
        got = await commands(env.client, Script(version_state=[MINE], resolve_collection=[q]))
    assert got == ["version_state", "admit_version", "resolve_collection"]
