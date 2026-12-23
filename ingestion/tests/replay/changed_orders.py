"""Workflows with the pinned name and a changed command order, to prove the gate fails (IWV-1).

Each is what a careless edit of ``IngestVersionWorkflow`` would look like. None is registered on
a worker; the replay test feeds the recorded histories to them and expects a failure.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.queues import ERASE_QUEUE, INGEST_CONTROL_QUEUE, INGEST_QUEUE
    from llm_ingestion_workers.types import EraseInput, IngestInput, Outcome
    from llm_ingestion_workers.workflows.names import ERASE_WORKFLOW, INGEST_WORKFLOW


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


@workflow.defn(name=ERASE_WORKFLOW)
class DeleteBeforeGate:
    """What an edit that moves a delete ahead of the erase gate looks like (IWV-7).

    A tenant erase saves its placement, then must wait out the soak and ask the gate. This one
    deletes first. No patch may do that: the replay of a recorded tenant erase has to fail.
    """

    @workflow.run
    async def run(self, inp: EraseInput) -> str:
        ids = [inp.tenant_id, inp.target_id, inp.scope]
        for name in ("read_placement", "delete_points"):
            await workflow.execute_activity(
                name,
                args=ids,
                result_type=Outcome,
                task_queue=ERASE_QUEUE,
                start_to_close_timeout=timedelta(seconds=30),
            )
        return "erased"


async def _head_then(*steps: str, inp: IngestInput) -> str:
    """``version_state``, ``admit_version``, ``resolve_collection`` as recorded, then ``steps``."""
    await _call("version_state", inp)
    await _call("admit_version", inp)
    for name in ("resolve_collection", *steps):
        await workflow.execute_activity(
            name,
            args=[inp.tenant_id, inp.document_version_id, "", inp.trace_id],
            result_type=Outcome,
            task_queue=INGEST_QUEUE,
            start_to_close_timeout=timedelta(seconds=30),
        )
    return "chunked"


@workflow.defn(name=INGEST_WORKFLOW)
class ChunkBeforeParse:
    """``chunk`` ahead of ``parse``: the chunk would have no IR to read."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        return await _head_then("chunk", "parse", inp=inp)


@workflow.defn(name=INGEST_WORKFLOW)
class EmbedAfterChunk:
    """``embed_store`` straight after ``chunk``, with no ``enrich``: the step the build must not
    run until ``enrich`` exists (it refuses an unenriched set, so the document would hold a day)."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        return await _head_then("parse", "chunk", "embed_store", inp=inp)
