"""Scripted activities for ``EraseScopeWorkflow`` on the time-skipping server (LI-15, LLD 17.1a).

The erase role's work activities and control activities, each answering from a ``Script``. Only
for what no real system gives on demand (a second ``wait`` from IAM, a hold that never ends, a
count that does not fall to zero). A script returns the Outcome shapes of LLD 4.4 and encodes none
of the engine's behaviour.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from temporalio.client import Client, WorkflowHandle
from temporalio.worker import Worker

from llm_ingestion_workers.queues import ERASE_CONTROL_QUEUE, ERASE_QUEUE, ROLE_QUEUES
from llm_ingestion_workers.types import EraseInput, OpenWorkIds, Outcome
from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow

from .cancel_probe import Sleeper, scripted
from .support import OK, Script

TENANT = "11111111-1111-1111-1111-111111111111"
TARGET = "33333333-3333-3333-3333-333333333333"
PROCEED = Outcome(kind="ok", code="proceed")
ZERO = Outcome(kind="ok", counts={"points": 0, "rows": 0, "objects": 0, "caches": 0})
LEFT = Outcome(kind="ok", counts={"points": 2, "rows": 0, "objects": 0, "caches": 0})
# what a delete answers when it removed nothing, and when it removed something
NONE_DELETED = {
    "delete_points": Outcome(kind="ok", counts={"points": 0}),
    "delete_rows": Outcome(kind="ok", counts={"chunk_rows": 0, "versions": 0, "tombstones": 0}),
    "delete_objects": Outcome(kind="ok", counts={"objects": 0}),
    "delete_caches": Outcome(kind="ok", counts={"caches": 0}),
}
REMOVED = {
    "delete_points": Outcome(kind="ok", counts={"points": 5}),
    "delete_rows": Outcome(kind="ok", counts={"chunk_rows": 5, "versions": 1, "tombstones": 0}),
    "delete_objects": Outcome(kind="ok", counts={"objects": 3}),
    "delete_caches": Outcome(kind="ok", counts={"caches": 2}),
}
CLOSED = Outcome(kind="ok", code="closed")
OPEN = Outcome(kind="wait", code="ack_timeout", counts={"open": 1})


class EraseScript(Script):
    """A script with the erase role's defaults: proceed, nothing open, nothing left."""

    def __init__(self, **replies: list) -> None:  # type: ignore[type-arg]
        replies.setdefault("erase_should_proceed", [PROCEED])
        replies.setdefault("list_open_work", [OpenWorkIds()])
        replies.setdefault("verify", [ZERO])
        replies.setdefault("await_closed", [CLOSED])
        for name, nothing in NONE_DELETED.items():
            replies.setdefault(name, [nothing])
        super().__init__(**replies)


def erase_input(
    scope: str = "document_version", target: str = TARGET, not_before: int = 0
) -> EraseInput:
    return EraseInput(scope, target, TENANT, "ledger", "trace", not_before)  # type: ignore[arg-type]


def erase_id(inp: EraseInput) -> str:
    return f"erase:{inp.scope}:{inp.target_id}"


@asynccontextmanager
async def erase_workers(
    client: Client, script: Script, real_await: bool = False
) -> AsyncIterator[None]:
    """``real_await`` registers the real ``await_closed`` on the client instead of the script's."""
    from llm_ingestion_workers.activities.cancel import CancelActivities

    r = ROLE_QUEUES["erase"]
    control = [n for n in r.control_activities if not (real_await and n == "await_closed")]
    extra = [CancelActivities(client, poll_s=0.1).await_closed] if real_await else []
    async with (
        Worker(
            client,
            task_queue=ERASE_QUEUE,
            workflows=[EraseScopeWorkflow, Sleeper],
            activities=scripted(script, *r.work_activities),
        ),
        Worker(
            client,
            task_queue=ERASE_CONTROL_QUEUE,
            activities=[*scripted(script, *control), *extra],
        ),
    ):
        yield


async def start(client: Client, inp: EraseInput, id_: str | None = None) -> WorkflowHandle:
    return await client.start_workflow(
        EraseScopeWorkflow.run,
        inp,
        id=id_ or erase_id(inp),
        task_queue=ERASE_QUEUE,
        execution_timeout=timedelta(days=365),
    )


async def run(client: Client, script: Script, inp: EraseInput, id_: str | None = None) -> str:
    async with erase_workers(client, script):
        return str(await (await start(client, inp, id_)).result())


def fresh_id() -> str:
    return str(uuid.uuid4())


__all__ = ["OK", "Script"]
