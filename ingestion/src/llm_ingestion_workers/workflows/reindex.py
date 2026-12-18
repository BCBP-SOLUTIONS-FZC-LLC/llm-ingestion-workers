"""``ReindexVersionWorkflow`` as far as the engine's steps go (LLD 6.2, 8.1).

It plans the retry (``prepare_reindex``) and then runs the ingest step loop from ``parse``. The
engine has no ``parse``, ``chunk``, ``enrich`` or ``embed_store`` yet, so ``REINDEX_STEPS`` is empty
and a planned retry ends ``planned``. Steps join ``steps.STEPS`` in ``ingest.py`` and this loop
picks them up from there.
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.tuning import WORKFLOW_ACTIVE_BOUND_SECONDS
    from llm_ingestion_workers.types import Continuation, ReindexInput
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.clock import ActiveClock
    from llm_ingestion_workers.workflows.ingest import STEPS
    from llm_ingestion_workers.workflows.reasons import bound_triple
    from llm_ingestion_workers.workflows.stepper import CONTINUATION_MEMO, Stepper, epoch
    from llm_ingestion_workers.workflows.steps import call

# The steps a retry runs: everything from ``parse`` on. The intake steps already ran the first time.
INTAKE_STEPS = ("resolve_collection", "intake_checks")
REINDEX_STEPS = tuple(s for s in STEPS if s not in INTAKE_STEPS)
# I-1 leaves the version ``quarantined`` and ``prepare_reindex`` moves it to ``parsing`` (S-06,
# Ingestion Service LLD 10.1); a redelivery finds it already ``parsing``. Any other state is not
# this workflow's. Ingestion Workers LLD 6.2 states the same two states (decided with the report).
MINE = frozenset({"quarantined", "parsing"})


@workflow.defn(name=names.REINDEX_WORKFLOW)
class ReindexVersionWorkflow:
    """A retry of a quarantined version. Id ``ingest:{version}:{attempt}``, attempt at least 1."""

    @workflow.run
    async def run(self, inp: ReindexInput) -> str:
        """Run to an end: ``gone``, ``not_mine``, ``quarantined`` or ``planned``."""
        if inp.attempt < 1:
            raise ApplicationError("a re-index attempt is at least 1", non_retryable=True)
        cont = workflow.memo_value(CONTINUATION_MEMO, None, type_hint=Continuation)
        now = epoch(workflow.now())
        steps = Stepper(inp, ActiveClock(cont.active_seconds if cont else 0, float(now)))
        stage = cont.stage if cont else "start"
        hold_started = cont.hold_started_at if cont and cont.hold_started_at else None
        if hold_started is not None:
            steps.clock.pause(float(now))

        s = await call("version_state", inp.tenant_id, inp.document_version_id)
        if s.kind == "gone":
            return names.END_GONE
        if s.kind != "ok" or s.code not in MINE:
            return names.END_NOT_MINE

        if stage == "start":
            plan = await call(
                "prepare_reindex", inp.tenant_id, inp.document_version_id, inp.request_id
            )
            if plan.kind != "ok":  # a refused request: the engine said why and closed it
                return names.END_GONE
            stage = REINDEX_STEPS[0] if REINDEX_STEPS else ""

        for step in REINDEX_STEPS[REINDEX_STEPS.index(stage) :] if stage else ():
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
        return names.END_PLANNED
