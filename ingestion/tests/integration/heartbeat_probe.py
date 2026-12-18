"""The smallest real workflow for ``test_heartbeat_and_stop``: one activity, with the heartbeat
timeout and the cancellation type of LLD 5.6. Unsandboxed: it imports nothing of the code under
test, and the sandbox would only slow the test module's own imports."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy

from llm_ingestion_workers.types import Outcome

QUEUE = "heartbeat-probe"
HEARTBEAT_S = 2  # the SDK sends a beat about every 0.8 x this


@workflow.defn(name="OneActivityProbe", sandboxed=False)
class OneActivity:
    """One activity with a heartbeat timeout; ``wait`` is LLD 5.6's ``WAIT_CANCELLATION_COMPLETED``."""

    @workflow.run
    async def run(self, name: str, args: list[Any], attempts: int) -> Outcome:
        return await workflow.execute_activity(  # type: ignore[no-any-return]
            name,
            args=args,
            result_type=Outcome,
            task_queue=QUEUE,
            start_to_close_timeout=timedelta(seconds=120),
            heartbeat_timeout=timedelta(seconds=HEARTBEAT_S),
            retry_policy=RetryPolicy(
                maximum_attempts=attempts, initial_interval=timedelta(seconds=1)
            ),
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )
