"""Activity- and process-side metrics, on ``fastapicommon`` (LLD 14.1, IWD-12).

Tier 3 collectors named ``llm_ingestion_workers_*``: ``fastapicommon`` checks the prefix, the
suffixes and the labels at construction and adds ``domain``, ``service`` and ``environment``. They
sit on the registry the ops server's ``/metrics`` serves. ``app_metrics()`` needs
``setup_observability`` to have run; where metrics are off every method does nothing.

The nine workflow-side metrics are ``metrics.py``. Not imported by workflow code.
"""

from __future__ import annotations

import time
import weakref
from pathlib import Path
from typing import Any

from cryptography import x509
from fastapicommon.metrics import (
    metrics_registry,
    new_counter,
    new_gauge,
    new_histogram,
    platform_metrics_enabled,
)

from llm_ingestion_workers.observability.metrics import PREFIX, _attrs

# Activities run for milliseconds (a state write) to hours (a parse): the registry's request
# buckets stop at seconds.
ACTIVITY_BUCKETS = (0.005, 0.025, 0.1, 0.5, 2, 10, 30, 120, 600, 1800, 3600, 7200)


# The registry gives the label ``outcome`` one vocabulary: success, failure (a business reason)
# and error (a fault). An activity's ``kind`` (LLD 19.1) keeps its detail on
# ``activity_outcomes_total``; on the duration histogram it folds into those three.
OUTCOMES = frozenset({"success", "failure", "error"})


def outcome_of_kind(kind: str) -> str:
    """``ok`` is success, ``error`` is error, any other kind (hold, quarantine, ...) is failure."""
    return "success" if kind == "ok" else "error" if kind == "error" else "failure"


def certificate_seconds_left(path: str) -> float:
    """Seconds until the certificate at ``path`` expires; an unreadable file reads as 0."""
    try:
        cert = x509.load_pem_x509_certificate(Path(path).read_bytes())
        return max(cert.not_valid_after_utc.timestamp() - time.time(), 0.0)
    except OSError, ValueError:
        return 0.0


class AppMetrics:
    """The five instruments of this side. Build once per registry (``app_metrics()``)."""

    def __init__(self) -> None:
        """Build the collectors, or none where metrics are off."""
        self.enabled = platform_metrics_enabled()
        if not self.enabled:
            return
        self._duration = new_histogram(
            PREFIX + "activity_duration_seconds",
            "One activity attempt, start to end",
            ["activity", "outcome"],
            buckets=ACTIVITY_BUCKETS,
        )
        self._outcomes = new_counter(
            PREFIX + "activity_outcomes_total",
            "How each activity attempt ended",
            ["activity", "kind", "code"],
        )
        self._parse_pages = new_counter(
            PREFIX + "parse_pages_total", "Pages parsed, by lane and outcome", ["lane", "outcome"]
        )
        self._slots = new_gauge(
            PREFIX + "slots_in_use", "Activity slots running now, by queue", ["queue"]
        )
        self._engine_info = new_gauge(
            PREFIX + "engine_info",
            "The engine release this pod runs (always 1)",
            ["engine_version"],
        )

    def activity_done(self, activity: str, kind: str, code: str, seconds: float) -> None:
        """One activity attempt ended as ``kind`` with ``code`` (empty for ``ok``)."""
        if self.enabled:
            self._duration.labels(
                **_attrs(activity=activity, outcome=outcome_of_kind(kind))
            ).observe(seconds)
            self._outcomes.labels(**_attrs(activity=activity, kind=kind, code=code)).inc()

    def parse_pages(self, lane: str, outcome: str, pages: int) -> None:
        """``pages`` pages of parse lane ``lane`` ended as ``outcome`` (success, failure, error)."""
        if outcome not in OUTCOMES:
            raise ValueError(f"outcome not in the registry's vocabulary: {outcome!r}")
        if self.enabled and pages > 0:
            self._parse_pages.labels(**_attrs(lane=lane, outcome=outcome)).inc(pages)

    def slot_taken(self, queue: str) -> None:
        """An activity started on ``queue``."""
        if self.enabled:
            self._slots.labels(**_attrs(queue=queue)).inc()

    def slot_freed(self, queue: str) -> None:
        """An activity on ``queue`` ended."""
        if self.enabled:
            self._slots.labels(**_attrs(queue=queue)).dec()

    def engine(self, version: str) -> None:
        """Record the engine release: one series with value 1."""
        if self.enabled:
            self._engine_info.labels(**_attrs(engine_version=version)).set(1)


# One instrument set per collector registry: a second registration of a name on the registry that
# ``/metrics`` serves is a duplicate series.
_by_registry: weakref.WeakKeyDictionary[Any, AppMetrics] = weakref.WeakKeyDictionary()
_disabled: AppMetrics | None = None


def app_metrics() -> AppMetrics:
    """The instruments of the active registry: built once per registry, then reused.

    ``setup_observability`` calls this at start, so a bad name fails the start, not an activity.
    """
    global _disabled
    if not platform_metrics_enabled():
        if _disabled is None:
            _disabled = AppMetrics()
        return _disabled
    registry = metrics_registry()
    existing = _by_registry.get(registry)
    if existing is None:
        existing = _by_registry[registry] = AppMetrics()
    return existing
