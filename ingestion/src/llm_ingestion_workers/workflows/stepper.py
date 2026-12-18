"""The step loop both ingest workflows share: admission, the hold loop, the quarantine (LLD 6, 8.1).

A plain object a workflow builds in ``run``; it holds no state of its own beyond the clock and
the input. The order of commands is the order of the pseudocode in LLD 8.1 and is pinned by
``tests/workflow`` and ``tests/replay``.
"""

from __future__ import annotations

from datetime import datetime

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.errors import HOLD_REASONS, UNCLASSIFIED
    from llm_ingestion_workers.observability.metrics import Metrics
    from llm_ingestion_workers.queues import INGEST_QUEUE
    from llm_ingestion_workers.tuning import HOLD_LIVENESS_BOUND_SECONDS
    from llm_ingestion_workers.types import Continuation, IngestInput, Outcome
    from llm_ingestion_workers.workflows.clock import ActiveClock
    from llm_ingestion_workers.workflows.reasons import (
        EXEMPT_HOLDS,
        STAGE_OF,
        liveness_triple,
        timeout_triple,
    )
    from llm_ingestion_workers.workflows.steps import (
        StepTimeout,
        call,
        call_work,
        sleep_with_jitter,
    )

CONTINUATION_MEMO = "continuation"


def epoch(now: datetime) -> int:
    """Whole epoch seconds of a ``workflow.now()``."""
    return int(now.timestamp())


def hold_code(code: str) -> str:
    """The hold code a workflow records and counts: one on the closed list, else ``unclassified``.

    A code the workers do not know is never exempt and alerts at once (LLD 8.2). The engine's
    wrappers already close the list, so this is the second guard, in the workflow's own code.
    """
    return code if code in HOLD_REASONS else UNCLASSIFIED


class Stepper:
    """The run of one version through its steps."""

    def __init__(self, inp: IngestInput, clock: ActiveClock) -> None:
        self.inp = inp
        self.clock = clock
        self.metrics = Metrics(workflow.metric_meter())

    def epoch_now(self) -> float:
        """Epoch seconds, from the workflow's clock only."""
        return float(epoch(workflow.now()))

    def args(self, step: str) -> tuple[str, ...]:
        """The arguments of a step; a step joins its workflow together with them."""
        i = self.inp
        if step == "resolve_collection":
            return (i.tenant_id, i.document_version_id, i.trace_id)
        raise KeyError(step)

    async def admit(self) -> None:
        """Admission waits are neither a hold nor active time (IWH-4)."""
        while True:
            r = await call("admit_version", self.inp.tenant_id, self.inp.document_version_id)
            if r.kind != "wait":
                return
            self.metrics.admission_wait()
            self.clock.pause(self.epoch_now())
            await workflow.sleep(r.seconds)
            self.clock.resume(self.epoch_now())

    async def quarantine(self, reason: str, stage: str, cause: str) -> Outcome:
        """The engine writes S-03 or S-05 and answers; the run ends quarantined either way."""
        await call(
            "quarantine_version",
            self.inp.tenant_id,
            self.inp.document_version_id,
            reason,
            stage,
            cause,
            self.inp.trace_id,
        )
        return Outcome(kind="quarantine", code=reason, stage=stage)

    async def run_step(self, step: str, hold_started: int | None) -> Outcome:
        """The hold loop of LLD 8.1. ``hold_started`` is set when a continue-as-new left a hold."""
        i = self.inp
        n = 0
        while True:
            try:
                r = await call_work(step, *self.args(step))
            except StepTimeout:
                reason, stage_name, cause = timeout_triple(step)
                return await self.quarantine(reason, stage_name, cause)
            if r.kind != "hold":
                if hold_started is not None:
                    await call("release_hold", i.tenant_id, i.document_version_id)
                    self.clock.resume(self.epoch_now())
                return r
            code = hold_code(r.code)
            now = epoch(workflow.now())
            if hold_started is None:
                await call("record_hold", i.tenant_id, i.document_version_id, code)
                hold_started = now
                self.clock.pause(float(now))
            if code not in EXEMPT_HOLDS and now - hold_started > HOLD_LIVENESS_BOUND_SECONDS:
                reason, stage_name, cause = liveness_triple(step, code)
                return await self.quarantine(reason, stage_name, cause)
            slept = await sleep_with_jitter(n)
            self.metrics.hold_wait(code, STAGE_OF[step], slept)
            if workflow.info().is_continue_as_new_suggested():
                # Only inside a hold wait, never mid-step (LI-4); the next run re-reads the row.
                self.metrics.continue_as_new(workflow.info().workflow_type)
                workflow.continue_as_new(
                    i,
                    memo={
                        CONTINUATION_MEMO: Continuation(
                            active_seconds=self.clock.active(self.epoch_now()),
                            hold_started_at=hold_started,
                            stage=step,
                        )
                    },
                    task_queue=INGEST_QUEUE,
                )
            s = await call("version_state", i.tenant_id, i.document_version_id)
            if s.kind == "gone":
                self.metrics.gone(workflow.info().workflow_type)
                return s
            n += 1
