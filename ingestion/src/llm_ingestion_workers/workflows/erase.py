"""``EraseScopeWorkflow`` for a document version and a tender (LLD 6.3, IWE-1 to IWE-3).

Not built, because the engine has no such function: the ``tenant`` scope (no tenant steps, no soak,
no IAM wait, no quiescence loop) and the steps ``delete_objects`` and ``delete_caches`` (no S3 and
no cache to delete). A tenant input ends ``refused`` with nothing deleted. The run ends where the
engine's real steps end: gate, cancel, fence, placement, points, rows, two verifies, ledger.

An erase never quarantines (LLD 6.3). A hold, or an answer that is not ``ok``, waits and tries the
same step again, for as long as it takes. It records no hold on the version row: the fence has
purged that row and a tender has none. AL-8 pages when an erase is too old.
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.exceptions import ActivityError, CancelledError

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.observability.metrics import Metrics
    from llm_ingestion_workers.queues import ERASE_CONTROL_QUEUE, ERASE_QUEUE, ROLE_QUEUES
    from llm_ingestion_workers.types import EraseInput, OpenWorkIds, Outcome
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.cancel import CLOSED, cancel_and_await
    from llm_ingestion_workers.workflows.erase_gate import decide_gate, id_matches_input
    from llm_ingestion_workers.workflows.stepper import hold_code
    from llm_ingestion_workers.workflows.steps import (
        StepTimeout,
        call,
        call_work,
        sleep_with_jitter,
    )

SCOPES_BUILT = ("document_version", "tender")
_CONTROL = frozenset(ROLE_QUEUES["erase"].control_activities)
# The label of the closed list for an erase step (LLD 14.2).
STAGE = "erase"


def _queue(name: str) -> str:
    return ERASE_CONTROL_QUEUE if name in _CONTROL else ERASE_QUEUE


@workflow.defn(name=names.ERASE_WORKFLOW)
class EraseScopeWorkflow:
    """Id ``erase:{scope}:{target_id}``, queue ``llm-ingestion-erase``."""

    @workflow.run
    async def run(self, inp: EraseInput) -> str:
        """Run to an end: ``erased``, ``abandoned``, ``refused`` or ``held``."""
        self.metrics = Metrics(workflow.metric_meter())
        self.inp = inp
        if not id_matches_input(workflow.info().workflow_id, inp):
            return self._end(names.END_REFUSED)  # IWE-2
        if inp.scope not in SCOPES_BUILT:
            return self._end(names.END_REFUSED)

        while True:
            if (end := await self._gate()) is not None:  # IWE-1, and again each pass (IWE-3)
                return self._end(end)
            await self._close_open_work()
            if inp.scope == "document_version":
                await self._erase("fence_and_hide", inp.tenant_id, inp.target_id, inp.trace_id)
            ids = (inp.tenant_id, inp.target_id, inp.scope)
            await self._erase("read_placement", *ids)
            await self._erase("delete_points", *ids)
            await self._erase("delete_rows", *ids)
            if not await self._clean(ids):
                self.metrics.erase_pass(inp.scope, False)
                continue
            if await self._close_open_work():  # LLD 6.3: close what is still open, verify again
                self.metrics.erase_pass(inp.scope, False)
                continue
            clean = await self._clean(ids)
            self.metrics.erase_pass(inp.scope, clean)
            if clean:
                break
        await self._erase(
            "ledger_and_publish", inp.tenant_id, inp.target_id, inp.scope, 0, 0, inp.trace_id
        )
        return self._end(names.END_ERASED)

    def _end(self, end: str) -> str:
        # ``workflow`` is the word "erase", not the type name; ``end`` as returned (LLD 14.1)
        self.metrics.workflow_end("erase", end)
        return end

    async def _gate(self) -> str | None:
        """None to go on; else the end. A first ``wait`` sleeps once, a second is a refusal."""
        waited = False
        while True:
            seconds = 0
            try:
                r = await call(
                    "erase_should_proceed",
                    self.inp.tenant_id,
                    self.inp.target_id,
                    self.inp.scope,
                    queue=_queue("erase_should_proceed"),
                )
                kind, code, seconds = r.kind, r.code, r.seconds
            except ActivityError as e:
                if isinstance(e.cause, CancelledError):
                    raise
                kind, code = None, ""  # an error is never a proceed
            action = decide_gate(kind, code, already_waited=waited)
            if action == "proceed":
                return None
            if action != "wait":
                return {
                    "abandoned": names.END_ABANDONED,
                    "held": names.END_HELD,
                }.get(action, names.END_REFUSED)
            waited = True
            await workflow.sleep(seconds)

    async def _open_work(self) -> OpenWorkIds:
        return await call(
            "list_open_work",
            self.inp.tenant_id,
            self.inp.target_id,
            self.inp.scope,
            queue=_queue("list_open_work"),
            result_type=OpenWorkIds,
        )

    async def _close_open_work(self) -> bool:
        """Cancel what the scope has running and wait for what it must not cancel (LLD 6.3).

        True when anything was open. Nothing is erased before every id is closed (IWC-6).
        """
        work = await self._open_work()
        for wid in work.cancel_ids:
            await cancel_and_await(wid, queue=ERASE_CONTROL_QUEUE)
        for wid in work.wait_ids:  # an erase is waited for, never cancelled (ING ID-33)
            await self._wait_closed(wid)
        return bool(work.cancel_ids or work.wait_ids)

    async def _wait_closed(self, wid: str) -> None:
        n = 0
        while True:
            try:
                r = await call("await_closed", [wid], queue=ERASE_CONTROL_QUEUE)
            except ActivityError as e:
                if isinstance(e.cause, CancelledError):
                    raise
                r = Outcome(kind="wait")  # a failed lookup is never "closed" (IWC-8)
            if (r.kind, r.code) == ("ok", CLOSED):
                return
            n += 1
            await sleep_with_jitter(n)

    async def _clean(self, ids: tuple[str, str, str]) -> bool:
        """One verify; True when nothing is left. Data left is a retry, never a quarantine."""
        v = await self._erase("verify", *ids)
        # a count the answer lacks is not zero
        return not (v.counts.get("points", 1) or v.counts.get("rows", 1))

    async def _erase(self, name: str, *args: object) -> Outcome:
        """One erase step in the hold loop of LLD 8.1, which never quarantines."""
        n = 0
        while True:
            try:
                r = await call_work(name, *args, queue=ERASE_QUEUE)
            except StepTimeout:
                r = Outcome(kind="hold", code="retries_exhausted")
            if r.kind == "ok":
                return r
            slept = await sleep_with_jitter(n)  # any other answer waits and tries again
            self.metrics.hold_wait(hold_code(r.code), STAGE, slept)
            if workflow.info().is_continue_as_new_suggested():
                # Safe here: every step repeats cleanly and the ledger keeps the placement, so the
                # next run starts again from the gate.
                self.metrics.continue_as_new(workflow.info().workflow_type)
                workflow.continue_as_new(self.inp, task_queue=ERASE_QUEUE)
            n += 1
