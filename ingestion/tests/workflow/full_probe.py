"""A workflow of the test's own that runs ``parse``, ``chunk`` and ``embed_store`` in a row.

``IngestVersionWorkflow`` stops before ``enrich``, whose engine function does not exist, so the code
after it (``embed_store``, then the cancel and supersede of the lower versions, EA-7) never runs
there. This one hands ``Stepper.pipeline`` the three steps that have wrappers, all as built, and
leaves ``enrich`` out (its call is not written: no engine function shows its shape), so that code
is run, under LI-15: no real system produces it until the Domain Profile Service and ``enrich``
exist. It proves the order and the hand-over, never the engine.
"""

from __future__ import annotations

from temporalio import workflow

from llm_ingestion_workers.types import IngestInput

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.clock import ActiveClock
    from llm_ingestion_workers.workflows.stepper import Stepper, epoch

STORE_ORDER = ("parse", "chunk", "embed_store")  # the steps that have wrappers


@workflow.defn(name="StoreOrderProbe")
class StoreOrder:
    """``parse``, ``chunk``, ``embed_store`` with ``embed_store`` built, then ``indexed``."""

    @workflow.run
    async def run(self, inp: IngestInput) -> str:
        steps = Stepper(inp, ActiveClock(0, float(epoch(workflow.now()))))
        built = frozenset(STORE_ORDER)
        return await steps.pipeline(STORE_ORDER, "parse", None, names.END_INDEXED, built)
