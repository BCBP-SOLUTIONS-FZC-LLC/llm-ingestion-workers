"""``IngestVersionWorkflow`` as far as the engine goes (LLD 6.1, 8.1).

The code follows the pseudocode of the Ingestion Workers LLD line for line: ``version_state``, the
admit loop, then the steps ``resolve_collection``, ``intake_checks``, ``parse``, ``chunk``,
``enrich``, ``embed_store`` (``stepper.ORDER``), each in the hold loop of LLD 8.1. The workflow
writes no state: every change is the engine's, inside an activity (LLD 6.1 notes).

**What runs today, and how it ends.** The engine has no ``intake_checks`` and no ``enrich`` (the
Domain Profile Service is not built). The run goes on until the first step that is not built and
ends there, naming where it stopped; it never skips a step and never runs one that would be
refused:

* a ``received`` version stops before ``intake_checks`` and ends ``resolved``: the placement is
  stored, and S-02 (``received`` to ``parsing``) is ``intake_checks``'s to write, so ``parse``
  could not accept the version anyway;
* a ``parsing`` version (intake already done; a redelivery, or a retry) runs ``parse`` and
  ``chunk``, stops before ``enrich`` and ends ``chunked``: the IR and the chunk set are in the
  working bucket, nothing is embedded, the version is still ``parsing``. ``embed_store`` refuses a
  chunk set that carries no ``profile`` block, which only ``enrich`` writes, so it is not run.

A version that ends ``resolved`` or ``chunked`` is not indexed. Nothing deploys these workers until
``enrich`` and ``intake_checks`` exist; then both ends go (see ``stepper.BUILT``).
"""

from __future__ import annotations

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.types import Continuation, IngestInput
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

# A version is this workflow's to run only in these states (ING 7.1.3 check 3).
MINE = frozenset({"received", "parsing"})
# ``intake_checks`` runs only while the version is ``received`` (LLD 6.1 notes).
# ``resolve_collection`` is idempotent and still asks for a ``parsing`` version, as it always has.
INTAKE = ("intake_checks",)


def steps_for(state: str, stage: str) -> tuple[tuple[str, ...], str]:
    """The steps a version in ``state`` runs, and the stage to resume at (one of them)."""
    order = tuple(s for s in ORDER if state == "received" or s not in INTAKE)
    return order, next(s for s in ORDER[ORDER.index(stage) :] if s in order)


@workflow.defn(name=names.INGEST_WORKFLOW)
class IngestVersionWorkflow:
    """First ingest of a version. Id ``ingest:{document_version_id}:0``, queue ``llm-ingestion``."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        """Run to an end: ``gone``, ``not_mine``, ``quarantined``, ``resolved`` or ``chunked``."""
        # The starter passes one argument. The SDK decodes a second, optional one as a plain dict,
        # so a continue-as-new carries its Continuation in the memo instead (LLD 5.7).
        cont = workflow.memo_value(CONTINUATION_MEMO, None, type_hint=Continuation)
        now = epoch(workflow.now())
        steps = Stepper(inp, ActiveClock(cont.active_seconds if cont else 0, float(now)), cont)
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
            stage = ORDER[0]

        if s.code == "parsing" and not patched("ingest-parse-chunk"):
            # as a run recorded before parse and chunk were wrapped ended: the placement, then done
            first = ORDER[0]
            return await steps.pipeline((first,), first, hold_started, names.END_RESOLVED)
        order, stage = steps_for(s.code, stage)
        return await steps.pipeline(order, stage, hold_started, names.END_INDEXED)
