"""W5.5: ``ReindexVersionWorkflow`` branches (LLD 6.2). Scripted results under LI-15.

Real-engine twin: ``tests/integration/test_reindex_real_engine.py`` (the real ``prepare_reindex``,
``parse`` and ``chunk`` on the real stack). After the plan the workflow runs the steps the engine
has, ``parse`` and ``chunk``, and ends ``chunked`` before ``enrich``, which is not built: the hold
loop it shares with the ingest workflow is proven by ``test_hold_rules.py`` over
``IngestVersionWorkflow`` and for these steps by ``test_ingest_pipeline.py``.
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
        Worker(
            client,
            task_queue=INGEST_QUEUE,
            workflows=[ReindexVersionWorkflow],
            activities=scripted(script, "parse", "chunk", "embed_store"),
        ),
        Worker(
            client,
            task_queue=INGEST_CONTROL_QUEUE,
            activities=scripted(
                script,
                "version_state",
                "prepare_reindex",
                "record_hold",
                "release_hold",
                "quarantine_version",
            ),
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


def test_a_retry_runs_everything_from_parse_on() -> None:
    """The intake steps ran the first time (LLD 6.2)."""
    assert REINDEX_STEPS == ("parse", "chunk", "enrich", "embed_store")


@pytest.mark.parametrize("code", ["quarantined", "parsing"])
async def test_a_quarantined_or_parsing_version_is_planned_parsed_and_chunked(code: str) -> None:
    """``enrich`` is not built, so the run ends ``chunked`` and ``embed_store`` is never asked."""
    async with time_skipping() as env:
        s = Script(
            version_state=[state(code)],
            prepare_reindex=[PLAN],
            parse=[Outcome(kind="ok", ref="IR", counts={"pages": 3})],
            chunk=[Outcome(kind="ok", ref="SET", counts={"chunks": 9})],
        )
        assert await run(env.client, s) == names.END_CHUNKED
    assert s.names() == ["version_state", "prepare_reindex", "parse", "chunk"]
    assert s.calls[1][1][2] == REQUEST, "the request id goes to the engine"
    assert s.calls[3][1] == (TENANT, VERSION, "IR", "trace"), "chunk is handed parse's key"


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
