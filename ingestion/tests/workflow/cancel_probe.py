"""Workflows and a scripted activity list for the cancel tests (the sandbox loads this module).

``Sleeper`` and ``Fails`` are targets for a cancel. ``CancelAndSupersede`` is what an erase or a
superseding ingest does with one id of ``cancel_ids``: the real ``workflows.cancel`` helper, driven
by a workflow of the test's own because ``embed_store`` (which returns ``cancel_ids``) does not
exist in the engine yet.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity, workflow
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers.types import Outcome

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.workflows.cancel import cancel_and_supersede

from .support import Script

CLOSED = Outcome(kind="ok", code="closed")
OPEN = Outcome(kind="wait", code="ack_timeout", counts={"open": 1})


@workflow.defn(name="SleeperProbe")
class Sleeper:
    """Sleeps; a cancel ends it at once."""

    @workflow.run
    async def run(self, seconds: int) -> str:
        await workflow.sleep(seconds)
        return "slept"


@workflow.defn(name="FailsProbe")
class Fails:
    """Ends in a failure."""

    @workflow.run
    async def run(self) -> str:
        raise ApplicationError("no", non_retryable=True)


@workflow.defn(name="CancelAndSupersedeProbe")
class CancelAndSupersede:
    """One id of ``cancel_ids``: cancel it, wait for the acknowledgement, supersede its version."""

    @workflow.run
    async def run(self, tenant_id: str, workflow_id: str, trace_id: str) -> str:
        return (await cancel_and_supersede(tenant_id, workflow_id, trace_id)).kind


def scripted(script: Script, *names: str) -> list[Callable[..., Any]]:
    """Activities of the given names whose answers are the script's (LI-15)."""

    def make(name: str) -> Callable[..., Any]:
        @activity.defn(name=name)
        async def run(*args: Any) -> Outcome:
            return await script._answer(name, args)  # noqa: SLF001 - the support class's own call

        return run

    return [make(n) for n in names]
