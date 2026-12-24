"""The same careless edit as ``changed_orders.ExtraCommand``, behind a patch marker (IWV-1).

``workflow.patched`` makes the new command run only for executions that start after the change, so
a recorded history replays unchanged. It is called directly here because this module is a test
helper, not workflow code (the registry's wrapper is for ``workflows/``).
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE
    from llm_ingestion_workers.types import IngestInput, Outcome
    from llm_ingestion_workers.workflows.names import INGEST_WORKFLOW

PATCH_ID = "extra-sleep-before-state"


@workflow.defn(name=INGEST_WORKFLOW)
class PatchedExtraCommand:
    """Adds a sleep before the first command, for new executions only."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        if workflow.patched(PATCH_ID):
            await workflow.sleep(1)
        out: Outcome = await workflow.execute_activity(
            "version_state",
            args=[inp.tenant_id, inp.document_version_id],
            result_type=Outcome,
            task_queue=INGEST_CONTROL_QUEUE,
            start_to_close_timeout=timedelta(seconds=30),
        )
        return "gone" if out.kind == "gone" else "not_mine"
