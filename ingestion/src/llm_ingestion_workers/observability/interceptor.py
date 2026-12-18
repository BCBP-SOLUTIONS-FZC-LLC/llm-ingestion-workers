"""One interceptor per worker: activity metrics, the slot gauge and one log line per attempt.

It runs inside the worker, so it can see what every activity returns: an ``Outcome`` carries a
``kind`` and a ``code`` (LLD 19.1); an exception counts as ``error`` with its ``ApplicationError``
type. That keeps the five activity-side metrics (LLD 14.1) out of the wrappers, which stay thin.
The log line carries the activity name, the outcome and the ``trace_id`` and ``correlation_id``
from the input, never an id of a tenant, tender, document or version (LLD 14.4).

``temporalio.activity`` is not imported here (IWD-7): the activity's name is read from the
definition the decorator leaves on the function.
"""

from __future__ import annotations

import time
from typing import Any

from fastapicommon.logging import get_logger
from temporalio.exceptions import ApplicationError
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    Interceptor,
)

from llm_ingestion_workers.observability.app_metrics import app_metrics

log = get_logger(__name__)
KINDS = frozenset({"ok", "hold", "quarantine", "gone", "wait", "refuse"})


def activity_name(fn: Any) -> str:
    """The registered name of an activity function."""
    definition = getattr(fn, "__temporal_activity_definition", None)
    return str(getattr(definition, "name", None) or getattr(fn, "__name__", "unknown"))


def outcome_of(result: Any) -> tuple[str, str]:
    """``(kind, code)`` of what an activity returned; anything that is not an outcome is ``ok``."""
    kind = getattr(result, "kind", "ok")
    code = getattr(result, "code", "")
    return (kind if kind in KINDS else "ok", code if isinstance(code, str) else "")


def failure_of(exc: BaseException) -> tuple[str, str]:
    """``("error", type)``: the ``ApplicationError`` type, else the exception class name."""
    if isinstance(exc, ApplicationError) and exc.type:
        return "error", exc.type
    return "error", type(exc).__name__


class _Activity(ActivityInboundInterceptor):
    def __init__(self, next_: ActivityInboundInterceptor, queue: str) -> None:
        super().__init__(next_)
        self._queue = queue

    async def execute_activity(self, input: ExecuteActivityInput) -> Any:  # noqa: A002
        metrics = app_metrics()
        name = activity_name(input.fn)
        first = input.args[0] if input.args else None
        trace_id = str(getattr(first, "trace_id", "") or "")
        correlation_id = str(getattr(first, "correlation_id", "") or "")
        metrics.slot_taken(self._queue)
        started = time.monotonic()
        kind, code = "error", "Cancelled"  # what a cancellation, the one BaseException, counts as
        try:
            result = await super().execute_activity(input)
            kind, code = outcome_of(result)
            return result
        except Exception as exc:
            kind, code = failure_of(exc)
            raise
        finally:
            seconds = time.monotonic() - started
            metrics.slot_freed(self._queue)
            metrics.activity_done(name, kind, code, seconds)
            log.info(
                "activity_done",
                activity=name,
                outcome=kind,
                code=code,
                trace_id=trace_id,
                correlation_id=correlation_id,
            )


class MetricsInterceptor(Interceptor):
    """Bound to one task queue: the slot gauge's ``queue`` label."""

    def __init__(self, queue: str) -> None:
        """``queue`` is the name of the queue the worker polls."""
        self._queue = queue

    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:  # noqa: A002
        """Wrap activity execution."""
        return _Activity(next, self._queue)
