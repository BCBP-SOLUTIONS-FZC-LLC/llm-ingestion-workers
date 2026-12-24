"""The ``ActiveClock`` (LLD 5.4, 6.1, IWH-4, IWH-6): active seconds only.

Active time is time since the start minus holds and admission waits. The clock reads no time of its
own: the workflow hands it ``workflow.now()`` as epoch seconds, so replay gives the same numbers.
A continue-as-new carries ``active_seconds`` in the ``Continuation`` and the next run resumes there.
"""

from __future__ import annotations


class ActiveClock:
    """Counts the seconds a workflow spent working, not waiting."""

    def __init__(self, carried_seconds: int, now: float) -> None:
        self._carried = float(carried_seconds)
        self._running_since: float | None = now

    def pause(self, now: float) -> None:
        """Stop counting (a hold or an admission wait begins). A second pause changes nothing."""
        if self._running_since is not None:
            self._carried += max(0.0, now - self._running_since)
            self._running_since = None

    def resume(self, now: float) -> None:
        """Count again (the wait ended). A second resume changes nothing."""
        if self._running_since is None:
            self._running_since = now

    def active(self, now: float) -> int:
        """Whole active seconds so far."""
        extra = 0.0 if self._running_since is None else max(0.0, now - self._running_since)
        return int(self._carried + extra)
