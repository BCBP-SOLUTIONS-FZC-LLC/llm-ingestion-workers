"""``EraseScopeWorkflow`` for a document version, a tender and a tenant (LLD 6.3, IWE-1 to IWE-3).

The run: for a tenant, save the placement and sleep to ``not_before`` (the soak); then the gate,
the cancel of what is open, the fence (a document version only), the placement, the deletes of
points, rows, objects and caches, a verify of all four stores, a second look at open work and a
second verify, and the ledger. A tenant repeats the pass until two in a row find nothing (a pass
that deleted anything, or found work open, is not clean), as the engine's ``erase_tenant`` does
(Ingestion Service LLD 8.4 step 1). A document version or a tender is one pass.

``delete_objects``, ``delete_caches``, the four-way verify and the tenant scope came with engine
0.4.0, so they sit behind the patch ``erase-objects-and-caches`` (IWV-1): a history recorded
before them replays the old order (points and rows only, a tenant ends ``refused``). Nothing
that deletes moves ahead of the gate (IWV-7).

An erase never quarantines (LLD 6.3). A hold, or an answer that is not ``ok``, waits and tries the
same step again, for as long as it takes. It records no hold on the version row: the fence has
purged that row and a tender or a tenant has none. AL-8 pages when an erase is too old.
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.exceptions import ActivityError, CancelledError

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.errors import SOAK_WAIT, UNCLASSIFIED
    from llm_ingestion_workers.observability.metrics import Metrics
    from llm_ingestion_workers.queues import ERASE_CONTROL_QUEUE, ERASE_QUEUE, ROLE_QUEUES
    from llm_ingestion_workers.types import EraseInput, OpenWorkIds, Outcome
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.cancel import CLOSED, cancel_and_await
    from llm_ingestion_workers.workflows.erase_gate import decide_gate, id_matches_input
    from llm_ingestion_workers.workflows.patches import patched
    from llm_ingestion_workers.workflows.stepper import epoch, hold_code
    from llm_ingestion_workers.workflows.steps import (
        StepTimeout,
        call,
        call_work,
        sleep_with_jitter,
    )

# a tenant: two passes in a row that find nothing (Ingestion Service LLD 8.4). Changing it changes
# command order, so it needs a patch (IWV-1).
CLEAN_PASSES = 2
_CONTROL = frozenset(ROLE_QUEUES["erase"].control_activities)
# The label of the closed list for an erase step (LLD 14.2).
STAGE = "erase"


def _queue(name: str) -> str:
    return ERASE_CONTROL_QUEUE if name in _CONTROL else ERASE_QUEUE


class _GateEnded(Exception):  # noqa: N818 - control flow inside the workflow, never leaves ``run``
    """The gate, asked again in the middle of a pass, said the erase must end."""

    def __init__(self, end: str) -> None:
        super().__init__(end)
        self.end = end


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
        self.new = patched("erase-objects-and-caches")  # engine 0.4.0: deletes, counts, tenant
        if inp.scope == "tenant" and not self.new:
            return self._end(names.END_REFUSED)  # as a run recorded before the patch ended

        # a tenant step the engine refuses (outside its contract) asks the gate again
        self.regate = inp.scope == "tenant" and patched("erase-tenant-regate")
        try:
            return await self._passes()
        except _GateEnded as ended:
            return self._end(ended.end)

    async def _passes(self) -> str:
        """The body of the run, from the placement to the ledger."""
        inp = self.inp
        ids = (inp.tenant_id, inp.target_id, inp.scope)
        if inp.scope == "tenant":
            await self._erase("read_placement", *ids)  # saved in the ledger before the soak
            await self._soak()
        quiet = 0  # a tenant: passes in a row that found nothing
        while True:
            if (end := await self._gate()) is not None:  # IWE-1, and again each pass (IWE-3)
                return self._end(end)
            busy = await self._close_open_work()
            if inp.scope == "document_version":
                await self._erase("fence_and_hide", inp.tenant_id, inp.target_id, inp.trace_id)
            await self._erase("read_placement", *ids)
            removed = await self._delete(ids)
            if not await self._clean(ids):
                self.metrics.erase_pass(inp.scope, False)
                quiet = 0
                continue
            if await self._close_open_work():  # LLD 6.3: close what is still open, verify again
                self.metrics.erase_pass(inp.scope, False)
                quiet = 0
                continue
            clean = await self._clean(ids)
            self.metrics.erase_pass(inp.scope, clean)
            if not clean:
                quiet = 0
                continue
            if inp.scope != "tenant":
                break
            quiet = 0 if busy or removed else quiet + 1
            if quiet >= CLEAN_PASSES:
                break
        # the counts are zero here: the verify above said so, and the engine counts again
        zero = (0, 0, inp.trace_id, 0, 0) if self.new else (0, 0, inp.trace_id)
        await self._erase("ledger_and_publish", *ids, *zero)
        return self._end(names.END_ERASED)

    def _end(self, end: str) -> str:
        # ``workflow`` is the word "erase", not the type name; ``end`` as returned (LLD 14.1)
        self.metrics.workflow_end("erase", end)
        return end

    async def _soak(self) -> None:
        """Sleep until ``not_before``, the end of the tenant soak (an input, never a clock read)."""
        left = self.inp.not_before - epoch(workflow.now())
        if left > 0:
            await workflow.sleep(left)

    async def _delete(self, ids: tuple[str, str, str]) -> bool:
        """The deletes of one pass; True when any of them removed something.

        A count the answer lacks is not zero: nothing then shows that nothing was removed.
        """
        steps = ["delete_points", "delete_rows"] + (
            ["delete_objects", "delete_caches"] if self.new else []
        )
        removed = False
        for name in steps:
            counts = (await self._erase(name, *ids)).counts
            keys = ("chunk_rows", "versions") if name == "delete_rows" else (name[7:],)
            removed = removed or any(counts.get(k, 1) for k in keys)
        return removed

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
            waited = waited or code != SOAK_WAIT  # only IAM's waits count (the soak is not)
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
        stores = ("points", "rows", "objects", "caches") if self.new else ("points", "rows")
        return not any(v.counts.get(k, 1) for k in stores)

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
            if self.regate and self.inp.scope == "tenant" and r.code == UNCLASSIFIED:
                # The engine raised outside its contract: for a tenant erase that includes "this
                # tenant is not being purged (any more)", which a retry would never cure. Ask the
                # gate; it ends the run on anything but a proceed (nothing more is deleted).
                if (end := await self._gate()) is not None:
                    raise _GateEnded(end)
            if workflow.info().is_continue_as_new_suggested():
                # Safe here: every step repeats cleanly and the ledger keeps the placement, so the
                # next run starts again from the gate.
                self.metrics.continue_as_new(workflow.info().workflow_type)
                workflow.continue_as_new(self.inp, task_queue=ERASE_QUEUE)
            n += 1
