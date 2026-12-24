"""Scripted activities for Temporal's time-skipping server (LI-15, LLD 17.1a).

Only for what no real system gives on demand: a 30-day hold, a clock edge, an activity that times
out on every attempt. A script returns the Outcome shapes of LLD 4.4 and encodes none of the
engine's behaviour. Every test that uses it says so and names its real-engine twin.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

from temporalio import activity
from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE
from llm_ingestion_workers.types import IngestInput, Outcome

TENANT = "11111111-1111-1111-1111-111111111111"
VERSION = "22222222-2222-2222-2222-222222222222"
INPUT = IngestInput(TENANT, VERSION, 0, "trace", "corr")
OK = Outcome(kind="ok")
RECEIVED = Outcome(kind="ok", code="received")
PARSING = Outcome(kind="ok", code="parsing")
MINE = RECEIVED  # a version the workflow runs; it stops before ``intake_checks`` (not built)
QUARANTINED = Outcome(kind="quarantine", code="stage_failure", stage="intake")


WORK = ("resolve_collection", "parse", "chunk", "embed_store")


class Sleep:
    """A reply that never comes: the attempt runs on until its start-to-close timeout cuts it."""


Reply = Outcome | Callable[[], Outcome] | Exception | Sleep


class Script:
    """Per activity name: a list of replies used in order, the last one repeating."""

    def __init__(self, work: tuple[str, ...] = WORK, **replies: list[Reply]) -> None:
        self.replies = replies
        self.work = work  # the work activities registered: what the engine has built
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def _answer(self, name: str, args: tuple[Any, ...]) -> Outcome:
        self.calls.append((name, args))
        queue = self.replies.get(name, [QUARANTINED if name == "quarantine_version" else OK])
        r = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(r, Sleep):
            await asyncio.sleep(3600)
        if isinstance(r, Exception):
            raise r
        assert not isinstance(r, Sleep)
        return r() if callable(r) else r

    def activities(self) -> tuple[list[Callable[..., Any]], list[Callable[..., Any]]]:
        def make(name: str) -> Callable[..., Any]:
            @activity.defn(name=name)
            async def run(*args: Any) -> Outcome:
                return await self._answer(name, args)

            return run

        work = [make(n) for n in self.work]
        control = [
            make(n)
            for n in (
                "version_state",
                "admit_version",
                "record_hold",
                "release_hold",
                "quarantine_version",
                "supersede_after_cancel",
                "await_closed",
            )
        ]
        return work, control

    def names(self) -> list[str]:
        return [n for n, _ in self.calls]


@asynccontextmanager
async def time_skipping() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_time_skipping(download_dest_dir=dest) as env:
        yield env


@asynccontextmanager
async def workers(client: Client, script: Script, workflows: list[type]) -> AsyncIterator[None]:
    work, control = script.activities()
    async with (
        Worker(client, task_queue=INGEST_QUEUE, workflows=workflows, activities=work),
        Worker(client, task_queue=INGEST_CONTROL_QUEUE, activities=control),
    ):
        yield
