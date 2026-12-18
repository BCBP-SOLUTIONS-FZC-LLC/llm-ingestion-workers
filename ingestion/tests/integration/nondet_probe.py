"""A workflow whose commands differ between its first run and a replay: a real non-determinism."""

from __future__ import annotations

from datetime import timedelta

from temporalio import activity, workflow

RUNS = [0]


@activity.defn(name="nondet_noop")
async def noop() -> str:
    return "x"


@workflow.defn(name="NondetProbe")
class Nondet:
    """First execution schedules an activity; a replay starts a timer in its place."""

    @workflow.run
    async def run(self) -> str:
        RUNS[0] += 1
        if RUNS[0] == 1:
            await workflow.execute_activity(noop, start_to_close_timeout=timedelta(seconds=10))
        else:
            await workflow.sleep(1)
        await workflow.sleep(1)
        return "x"
