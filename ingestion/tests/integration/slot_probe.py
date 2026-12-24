"""Workflows for the control-queue test (W5.8). They run on a queue of their own and only schedule.

The activities they schedule are the real ones, run by the real worker process on the erase
queues. The sandbox loads this module, so it imports temporalio and the plain types only.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, TimeoutError

from llm_ingestion_workers.queues import ERASE_CONTROL_QUEUE, ERASE_QUEUE

PROBE_QUEUE = "wg-slot-probe"
ONCE = RetryPolicy(maximum_attempts=1)


@workflow.defn(name="SlotHolderProbe")
class SlotHolder:
    """One real ``delete_points`` of a tender erase: it holds a work slot until it ends."""

    @workflow.run
    async def run(self, tenant: str, tender: str) -> str:
        out = await workflow.execute_activity(
            "delete_points",
            args=[tenant, tender, "tender"],
            task_queue=ERASE_QUEUE,
            start_to_close_timeout=timedelta(seconds=1800),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=ONCE,
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )
        return str(out["kind"])


@workflow.defn(name="ControlCallsProbe")
class ControlCalls:
    """Real control activities of the erase role, one after the other, on its control queue."""

    @workflow.run
    async def run(self, tenant: str, version: str, tender: str) -> list[str]:
        done = []
        for name, args in (
            ("version_state", [tenant, version]),
            ("record_hold", [tenant, version, "gateway_quota"]),
            ("release_hold", [tenant, version]),
            ("list_open_work", [tenant, tender, "tender"]),
        ):
            await workflow.execute_activity(
                name,
                args=args,
                task_queue=ERASE_CONTROL_QUEUE,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=ONCE,
            )
            done.append(name)
        return done


@workflow.defn(name="WorkQueueCallProbe")
class WorkQueueCall:
    """The negative control: a short real work activity (``verify``) on the busy work queue."""

    @workflow.run
    async def run(self, tenant: str, tender: str) -> str:
        try:
            await workflow.execute_activity(
                "verify",
                args=[tenant, tender, "tender"],
                task_queue=ERASE_QUEUE,
                start_to_close_timeout=timedelta(seconds=30),
                schedule_to_start_timeout=timedelta(seconds=5),
                retry_policy=ONCE,
            )
        except ActivityError as e:
            if isinstance(e.cause, TimeoutError):
                return "starved"  # nobody picked it up in 5 s
            raise
        return "served"
