"""W5.5: ``ReindexVersionWorkflow`` branches (LLD 6.2). Scripted results under LI-15.

Real-engine twin: ``tests/integration/test_reindex_real_engine.py`` (the real ``prepare_reindex`` on
the real stack). The workflow ends at ``prepare_reindex`` because the engine has no ``parse``,
``chunk``, ``enrich`` or ``embed_store`` yet: the hold loop it shares with the ingest workflow is
proven by ``test_hold_rules.py`` over ``IngestVersionWorkflow``.
"""

from __future__ import annotations

import uuid

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE
from llm_ingestion_workers.types import Outcome, ReindexInput
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.reindex import REINDEX_STEPS, ReindexVersionWorkflow

from .cancel_probe import scripted
from .support import TENANT, VERSION, Script, time_skipping

REQUEST = "33333333-3333-3333-3333-333333333333"
PLAN = Outcome(kind="ok", counts={"keep_ir": 1, "attempt": 1, "moved": 1})


async def run(client: Client, script: Script, attempt: int = 1) -> str:
    inp = ReindexInput(TENANT, VERSION, attempt, "trace", "corr", REQUEST)
    async with (
        Worker(client, task_queue=INGEST_QUEUE, workflows=[ReindexVersionWorkflow]),
        Worker(
            client,
            task_queue=INGEST_CONTROL_QUEUE,
            activities=scripted(script, "version_state", "prepare_reindex"),
        ),
    ):
        return await client.execute_workflow(
            ReindexVersionWorkflow.run,
            inp,
            id=f"ingest:{uuid.uuid4()}:{max(attempt, 0)}",
            task_queue=INGEST_QUEUE,
        )


def state(code: str) -> Outcome:
    return Outcome(kind="ok", code=code)


def test_no_engine_step_follows_the_plan_yet() -> None:
    """When ``parse`` joins the steps of ``ingest.py`` this must fail and the rows be written."""
    assert REINDEX_STEPS == ()


@pytest.mark.parametrize("code", ["quarantined", "parsing"])
async def test_a_quarantined_or_parsing_version_is_planned(code: str) -> None:
    async with time_skipping() as env:
        s = Script(version_state=[state(code)], prepare_reindex=[PLAN])
        assert await run(env.client, s) == names.END_PLANNED
    assert s.names() == ["version_state", "prepare_reindex"]
    assert s.calls[1][1][2] == REQUEST, "the request id goes to the engine"


async def test_a_gone_version_ends_quietly() -> None:
    async with time_skipping() as env:
        s = Script(version_state=[Outcome(kind="gone", code="version")])
        assert await run(env.client, s) == names.END_GONE
    assert s.names() == ["version_state"]


@pytest.mark.parametrize("code", ["received", "indexed", "superseded", "purged", ""])
async def test_a_version_in_another_state_is_not_this_workflows(code: str) -> None:
    async with time_skipping() as env:
        s = Script(version_state=[state(code)])
        assert await run(env.client, s) == names.END_NOT_MINE
    assert s.names() == ["version_state"]


async def test_a_refused_request_ends_quietly_and_runs_nothing_more() -> None:
    async with time_skipping() as env:
        s = Script(
            version_state=[state("quarantined")],
            prepare_reindex=[Outcome(kind="gone", code="superseded")],
        )
        assert await run(env.client, s) == names.END_GONE
    assert s.names() == ["version_state", "prepare_reindex"]


async def test_an_attempt_below_one_fails_the_workflow_for_good() -> None:
    async with time_skipping() as env:
        with pytest.raises(WorkflowFailureError) as e:
            await run(env.client, Script(), attempt=0)
        assert isinstance(e.value.cause, ApplicationError) and e.value.cause.non_retryable
