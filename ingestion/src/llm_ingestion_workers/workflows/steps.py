"""How a workflow schedules an activity and waits out a hold (LLD 5.6, 8.1).

Workflow code: no clock but ``workflow.now()``, no randomness but ``workflow.random()`` (IWT-2).
Timeouts and attempts come from ``tuning.ACTIVITY_POLICIES`` so a number lives in one place.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, overload

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError, TimeoutError

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.errors import UNCLASSIFIED, UNCLASSIFIED_TYPE
    from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE
    from llm_ingestion_workers.tuning import (
        ACTIVITY_POLICIES,
        HOLD_BACKOFF_BASE_SECONDS,
        HOLD_BACKOFF_CAP_SECONDS,
        PARSE_SCHEDULE_TO_CLOSE_SECONDS,
    )
    from llm_ingestion_workers.types import Outcome

CONTROL_ACTIVITIES = frozenset(
    {
        "admit_version", "version_state", "record_hold", "release_hold", "quarantine_version",
        "supersede_after_cancel", "prepare_reindex", "report_result", "promotion_state",
        "await_closed", "erase_should_proceed", "list_open_work",
    }
)  # fmt: skip


@overload
async def call(name: str, *args: Any, queue: str | None = None) -> Outcome: ...
@overload
async def call[T](name: str, *args: Any, queue: str | None, result_type: type[T]) -> T: ...
async def call(
    name: str, *args: Any, queue: str | None = None, result_type: type[Any] = Outcome
) -> Any:
    """Schedule one activity by its pinned name on its queue, with its row of LLD 5.6.

    ``queue`` is for a control activity both roles register (``await_closed``): each role has its
    own control queue, and the caller knows which role it is (LLD 5.3). ``result_type`` is for the
    one activity that answers with something other than an ``Outcome`` (``list_open_work``).
    """
    p = ACTIVITY_POLICIES[name]
    result: Any = await workflow.execute_activity(
        name,
        args=list(args),
        result_type=result_type,
        task_queue=queue or (INGEST_CONTROL_QUEUE if name in CONTROL_ACTIVITIES else INGEST_QUEUE),
        start_to_close_timeout=timedelta(seconds=p.start_to_close_s),
        schedule_to_close_timeout=(
            timedelta(seconds=PARSE_SCHEDULE_TO_CLOSE_SECONDS) if name == "parse" else None
        ),
        heartbeat_timeout=timedelta(seconds=p.heartbeat_s) if p.heartbeat_s else None,
        retry_policy=RetryPolicy(
            initial_interval=timedelta(seconds=1),
            backoff_coefficient=2.0,
            maximum_interval=timedelta(seconds=p.backoff_cap_s),
            maximum_attempts=p.attempts,
        ),
        cancellation_type=(
            workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED
            if p.wait_for_cancel
            else workflow.ActivityCancellationType.TRY_CANCEL
        ),
    )
    return result


class StepTimeout(Exception):
    """Every attempt of a work activity timed out: the step is quarantined, not held (IWH-5)."""


async def call_work(name: str, *args: Any, queue: str | None = None) -> Outcome:
    """A work activity, with exhausted attempts turned into a hold or a timeout (IWH-2, IWH-5).

    A timeout on every attempt raises ``StepTimeout``; any other exhausted failure comes back as
    ``Outcome(kind="hold", code="retries_exhausted")``, or ``unclassified`` for an unknown error.
    Cancellation is never caught: a cancelled workflow writes nothing on the way out (IWC-2).
    """
    try:
        out: Outcome = await call(name, *args, queue=queue)
        return out
    except ActivityError as e:
        if isinstance(e.cause, CancelledError):
            raise
        if isinstance(e.cause, TimeoutError):
            raise StepTimeout from None
        cause_type = getattr(e.cause, "type", "")
        return Outcome(
            kind="hold",
            code=UNCLASSIFIED if cause_type == UNCLASSIFIED_TYPE else "retries_exhausted",
        )


async def sleep_with_jitter(n: int) -> float:
    """Full jitter (IWH-1): 0 to ``min(cap, base * 2^n)`` seconds, from ``workflow.random()``.

    Returns the seconds slept, for the hold-wait metric.
    """
    ceiling = min(HOLD_BACKOFF_CAP_SECONDS, HOLD_BACKOFF_BASE_SECONDS * 2 ** min(n, 30))
    seconds = workflow.random().uniform(0, ceiling)
    await workflow.sleep(timedelta(seconds=seconds))
    return seconds
