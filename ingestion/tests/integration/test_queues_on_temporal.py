"""W0.5 on a real Temporal dev server: the four queue names and the registration lists.

Each role gets a work worker and a control worker, as in LLD 3.4. The activities here return their
own queue; they stand for nothing (the real ones are the engine's wrappers, built elsewhere). The
test proves routing: a workflow reaches every listed activity on its queue, and an activity of the
other role is not registered, so Temporal's worker refuses it (IWQ-2).
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta

import pytest
from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.queues import ROLE_QUEUES, Role, RoleQueues

pytestmark = pytest.mark.integration

ONCE = RetryPolicy(maximum_attempts=1)


def _activity(name: str) -> Callable[[], Awaitable[str]]:
    @activity.defn(name=name)
    async def run() -> str:
        return activity.info().task_queue

    return run  # type: ignore[no-any-return]


@workflow.defn(name="QueueProbeWorkflow")
class _Probe:
    """Calls every listed activity on the queue its list names; then one that is not registered."""

    @workflow.run
    async def run(self, role: str, foreign: str) -> dict[str, str]:
        from llm_ingestion_workers.queues import ROLE_QUEUES

        r = ROLE_QUEUES[role]  # type: ignore[index]
        seen: dict[str, str] = {}
        for names, queue in ((r.work_activities, r.work), (r.control_activities, r.control)):
            for n in names:
                seen[n] = await workflow.execute_activity(
                    n,
                    task_queue=queue,
                    start_to_close_timeout=timedelta(seconds=10),
                    retry_policy=ONCE,
                )
        try:
            await workflow.execute_activity(
                foreign,
                task_queue=r.work,
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=ONCE,
            )
        except ActivityError as e:
            seen["__foreign__"] = getattr(e.cause, "type", "") or type(e.cause).__name__
        return seen


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as e:
        yield e


async def _run_role(env: WorkflowEnvironment, role: Role, foreign: str) -> dict[str, str]:
    r: RoleQueues = ROLE_QUEUES[role]
    work = Worker(
        env.client,
        task_queue=r.work,
        workflows=[_Probe],
        activities=[_activity(n) for n in r.work_activities],
    )
    control = Worker(
        env.client, task_queue=r.control, activities=[_activity(n) for n in r.control_activities]
    )
    async with work, control:
        return await env.client.execute_workflow(
            _Probe.run, args=[role, foreign], id=f"probe-{role}", task_queue=r.work
        )


@pytest.mark.parametrize(("role", "foreign"), [("ingest", "read_placement"), ("erase", "parse")])
async def test_each_role_reaches_its_activities_on_its_queues(
    env: WorkflowEnvironment, role: Role, foreign: str
) -> None:
    seen = await _run_role(env, role, foreign)
    r = ROLE_QUEUES[role]
    for n in r.work_activities:
        assert seen[n] == r.work
    for n in r.control_activities:
        assert seen[n] == r.control
    # the worker, not a timeout, refuses: the activity type is not registered there
    assert seen["__foreign__"] == "NotFoundError", seen["__foreign__"]
