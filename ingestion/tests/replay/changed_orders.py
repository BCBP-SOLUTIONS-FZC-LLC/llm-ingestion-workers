"""Workflows with the pinned name and a changed command order, to prove the gate fails (IWV-1).

Each is what a careless edit of ``IngestVersionWorkflow`` would look like. None is registered on
a worker; the replay test feeds the recorded histories to them and expects a failure.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE
    from llm_ingestion_workers.types import IngestInput, Outcome
    from llm_ingestion_workers.workflows.names import INGEST_WORKFLOW


async def _call(name: str, inp: IngestInput) -> Outcome:
    out: Outcome = await workflow.execute_activity(
        name,
        args=[inp.tenant_id, inp.document_version_id],
        result_type=Outcome,
        task_queue=INGEST_CONTROL_QUEUE,
        start_to_close_timeout=timedelta(seconds=30),
    )
    return out


@workflow.defn(name=INGEST_WORKFLOW)
class AdmitBeforeState:
    """Swaps the first two commands: ``admit_version`` is asked before ``version_state``."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        await _call("admit_version", inp)
        await _call("version_state", inp)
        return "gone"


@workflow.defn(name=INGEST_WORKFLOW)
class ExtraCommand:
    """Adds a command with no patch: a sleep before anything else."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        await workflow.sleep(1)
        await _call("version_state", inp)
        return "gone"
