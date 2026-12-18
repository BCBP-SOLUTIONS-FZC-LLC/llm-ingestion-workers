"""``IngestVersionWorkflow`` as far as ``resolve_collection`` (LLD 6.1, 8.1).

The code follows the pseudocode of the Ingestion Workers LLD line for line. The steps after
``resolve_collection`` join ``STEPS`` as their engine functions land; until then a version whose
collection is resolved ends ``resolved``. The workflow writes no state: every change is the
engine's, inside an activity (LLD 6.1 notes).
"""

from __future__ import annotations

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.tuning import WORKFLOW_ACTIVE_BOUND_SECONDS
    from llm_ingestion_workers.types import Continuation, IngestInput
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.clock import ActiveClock
    from llm_ingestion_workers.workflows.reasons import bound_triple
    from llm_ingestion_workers.workflows.stepper import CONTINUATION_MEMO, Stepper, epoch
    from llm_ingestion_workers.workflows.steps import call

STEPS = ("resolve_collection",)
# A version is this workflow's to run only in these states (ING 7.1.3 check 3).
MINE = frozenset({"received", "parsing"})


@workflow.defn(name=names.INGEST_WORKFLOW)
class IngestVersionWorkflow:
    """First ingest of a version. Id ``ingest:{document_version_id}:0``, queue ``llm-ingestion``."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        """Run to an end: ``gone``, ``not_mine``, ``quarantined`` or ``resolved``."""
        # The starter passes one argument. The SDK decodes a second, optional one as a plain dict,
        # so a continue-as-new carries its Continuation in the memo instead (LLD 5.7).
        cont = workflow.memo_value(CONTINUATION_MEMO, None, type_hint=Continuation)
        now = epoch(workflow.now())
        steps = Stepper(inp, ActiveClock(cont.active_seconds if cont else 0, float(now)))
        stage = cont.stage if cont else "start"
        hold_started = cont.hold_started_at if cont and cont.hold_started_at else None
        if hold_started is not None:
            steps.clock.pause(float(now))  # a run that continues from a hold begins inside it

        s = await call("version_state", inp.tenant_id, inp.document_version_id)
        if s.kind == "gone":
            return names.END_GONE
        if s.kind != "ok" or s.code not in MINE:
            return names.END_NOT_MINE

        if stage == "start":
            await steps.admit()
            stage = STEPS[0]

        for step in STEPS[STEPS.index(stage) :]:
            r = await steps.run_step(step, hold_started)
            hold_started = None
            if r.kind == "quarantine":
                return names.END_QUARANTINED
            if r.kind == "gone":
                return names.END_GONE
            if steps.clock.active(steps.epoch_now()) > WORKFLOW_ACTIVE_BOUND_SECONDS:
                reason, stage_name, cause = bound_triple(step)
                await steps.quarantine(reason, stage_name, cause)
                return names.END_QUARANTINED
        return names.END_RESOLVED
