"""Workflow-side metrics, on Temporal's ``MetricMeter`` (LLD 14.1, IWD-12).

Workflow code runs in Temporal's sandbox and may not import ``fastapicommon``, so the nine metrics
that can only be recorded from inside a workflow use ``workflow.metric_meter()``. That meter is
replay-aware (nothing is counted twice on replay) and is served by the Temporal runtime's endpoint
(port 9464), next to the SDK's own telemetry, with the central labels as the runtime's global tags.
The other five metrics are ``app_metrics.py`` on ``fastapicommon``.

This module imports ``temporalio.common`` only, so a workflow may import it. Labels come from the
closed list of LLD 14.2; ``_attrs`` raises on any other name, so an id or content can never become
a label (IWD-6).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from temporalio.common import MetricMeter

PREFIX = "llm_ingestion_workers_"
ALLOWED_LABELS = frozenset(
    {
        "activity",
        "outcome",
        "kind",
        "code",
        "stage",
        "workflow",
        "end",
        "queue",
        "lane",
        "scope",
        "clean",
        "engine_version",
        "reason",
        "class",
    }
)
# The SDK's default histogram buckets suit milliseconds; these durations are seconds to days.
BUCKETS: Mapping[str, Sequence[float]] = {
    PREFIX + "hold_wait_seconds": (1, 30, 60, 300, 900, 3600, 14400, 43200, 86400),
    PREFIX + "cancel_ack_seconds": (0.1, 0.5, 1, 2, 5, 10, 30, 60, 120),
}


def _attrs(**labels: str) -> dict[str, str]:
    """The labels as given, or ``ValueError`` naming the one that is not on the closed list."""
    bad = set(labels) - ALLOWED_LABELS
    if bad:
        raise ValueError(f"label not allowed: {sorted(bad)}")  # a name, never a value
    return labels


class Metrics:
    """The workflow-side instruments. Cheap to build: make one per workflow run."""

    def __init__(self, meter: MetricMeter) -> None:
        """Create the instruments on ``meter`` (``workflow.metric_meter()`` in a workflow)."""
        self._hold_waits = meter.create_counter(
            PREFIX + "hold_waits_total", "Hold waits started, by hold code and stage"
        )
        self._hold_wait_seconds = meter.create_histogram_float(
            PREFIX + "hold_wait_seconds", "How long one hold wait slept", "s"
        )
        self._admission_waits = meter.create_counter(
            PREFIX + "admission_waits_total", "Waits because admission was refused for now"
        )
        self._workflow_ends = meter.create_counter(
            PREFIX + "workflow_ends_total", "Workflows that ended, by how"
        )
        self._cancel_ack = meter.create_histogram_float(
            PREFIX + "cancel_ack_seconds", "Cancel requested to the acknowledgement", "s"
        )
        self._cancel_ack_timeouts = meter.create_counter(
            PREFIX + "cancel_ack_timeouts_total", "Cancels whose acknowledgement never came"
        )
        self._gone = meter.create_counter(
            PREFIX + "gone_total", "Workflows that found their rows purged or superseded"
        )
        self._continue_as_new = meter.create_counter(
            PREFIX + "continue_as_new_total", "Continue-as-new transitions"
        )
        self._erase_passes = meter.create_counter(
            PREFIX + "erase_passes_total", "Erase passes, by scope and whether the pass was clean"
        )

    def hold_wait(self, code: str, stage: str, seconds: float) -> None:
        """One hold wait of ``seconds`` for hold ``code`` while at ``stage``."""
        self._hold_waits.add(1, _attrs(code=code, stage=stage))
        self._hold_wait_seconds.record(seconds, _attrs(code=code))

    def admission_wait(self) -> None:
        """Admission said wait."""
        self._admission_waits.add(1)

    def workflow_end(self, workflow: str, end: str) -> None:
        """A workflow of type ``workflow`` ended as ``end`` (``indexed``, ``erased``, ...)."""
        self._workflow_ends.add(1, _attrs(workflow=workflow, end=end))

    def cancel_ack(self, workflow: str, seconds: float) -> None:
        """The acknowledgement of a cancel arrived after ``seconds``."""
        self._cancel_ack.record(seconds, _attrs(workflow=workflow))

    def cancel_ack_timeout(self, workflow: str) -> None:
        """The acknowledgement of a cancel did not arrive in time."""
        self._cancel_ack_timeouts.add(1, _attrs(workflow=workflow))

    def gone(self, workflow: str) -> None:
        """The workflow ended quietly because its target is gone."""
        self._gone.add(1, _attrs(workflow=workflow))

    def continue_as_new(self, workflow: str) -> None:
        """The workflow is about to continue as new."""
        self._continue_as_new.add(1, _attrs(workflow=workflow))

    def erase_pass(self, scope: str, clean: bool) -> None:
        """An erase pass finished; ``clean`` is whether verification found nothing left."""
        self._erase_passes.add(1, _attrs(scope=scope, clean="true" if clean else "false"))
