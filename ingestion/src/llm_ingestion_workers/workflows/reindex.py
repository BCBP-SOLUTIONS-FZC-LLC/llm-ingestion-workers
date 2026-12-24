"""``ReindexVersionWorkflow`` as far as the engine's steps go (LLD 6.2, 8.1).

It plans the retry (``prepare_reindex``, which moves the version to ``parsing``, S-06) and then runs
the ingest step loop from ``parse``: the intake steps already ran the first time. Like the ingest
workflow it runs until the first step that is not built and ends there (``stepper.BUILT``): today
``parse`` and ``chunk`` run and the run ends ``chunked``, before ``enrich``. A version that ends
``chunked`` is still ``parsing`` and is not indexed.

``prepare_reindex`` says whether the IR is still live (``keep_ir``). The workflow does not use it:
no engine function returns the key of an IR already written, and ``parse`` is idempotent (the IR is
content-addressed, finished OCR pages come from the cache), so parsing again is the retry whichever
the plan says. This is the build's choice, recorded in the Ingestion Workers LLD 6.2.
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.types import Continuation, ReindexInput
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.clock import ActiveClock
    from llm_ingestion_workers.workflows.patches import patched
    from llm_ingestion_workers.workflows.stepper import (
        CONTINUATION_MEMO,
        ORDER,
        Stepper,
        epoch,
    )
    from llm_ingestion_workers.workflows.steps import call

# The steps a retry runs: everything from ``parse`` on. The intake steps already ran the first time.
INTAKE_STEPS = ("resolve_collection", "intake_checks")
REINDEX_STEPS = tuple(s for s in ORDER if s not in INTAKE_STEPS)
# I-1 leaves the version ``quarantined`` and ``prepare_reindex`` moves it to ``parsing`` (S-06,
# Ingestion Service LLD 10.1); a redelivery finds it already ``parsing``. Any other state is not
# this workflow's. Ingestion Workers LLD 6.2 states the same two states (decided with the report).
MINE = frozenset({"quarantined", "parsing"})


@workflow.defn(name=names.REINDEX_WORKFLOW)
class ReindexVersionWorkflow:
    """A retry of a quarantined version. Id ``ingest:{version}:{attempt}``, attempt at least 1."""

    @workflow.run
    async def run(self, inp: ReindexInput) -> str:
        """Run to an end: ``gone``, ``not_mine``, ``quarantined``, ``planned`` or ``chunked``."""
        if inp.attempt < 1:
            raise ApplicationError("a re-index attempt is at least 1", non_retryable=True)
        cont = workflow.memo_value(CONTINUATION_MEMO, None, type_hint=Continuation)
        now = epoch(workflow.now())
        steps = Stepper(inp, ActiveClock(cont.active_seconds if cont else 0, float(now)), cont)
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
            stage = REINDEX_STEPS[0]

        if not patched("reindex-parse-chunk"):
            return names.END_PLANNED  # as a run recorded before parse and chunk were wrapped ended
        return await steps.pipeline(REINDEX_STEPS, stage, hold_started, names.END_INDEXED)
