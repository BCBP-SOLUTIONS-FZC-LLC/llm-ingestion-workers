"""W0.10 proof: the platform's metrics linter over both real scrapes (LLD 14.1, 14.2, IWD-12).

The scrapes are of a real worker (``worker.run``) on a real Temporal dev server with the real
engine: the ops server's ``/metrics`` and the Temporal runtime's endpoint, after one workflow has
run through the work and control queues. ``check`` and ``check --strict`` (library-owned proposed
entries allowed, as in the Ingestion Service) must pass on the first. On the second, the SDK's own
``temporal_*`` series are the one named finding the registry cannot classify (IWD-12): the test
pins exactly that and fails on anything else, and on a missing central label.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

from llm_ingestion_workers.observability.metrics import PREFIX
from tests.support_wb_stack import (
    Stack,
    run_and_scrape,
    stack,  # noqa: F401 - the fixture
    stack_is_up,  # noqa: F401 - the autouse fixture
)

pytestmark = pytest.mark.integration

LINT = Path(sys.executable).parent / "fastapicommon-metricslint"
LIBRARY_OWNERS = "platform-gincommon,platform-pgcommon,platform-events"
CENTRAL = ('domain="llm"', 'service="llm-ingestion-workers"', 'environment="test"')


def lint(text: str, *args: str) -> subprocess.CompletedProcess[str]:
    """The linter over one scrape, on stdin."""
    return subprocess.run(  # noqa: S603
        [str(LINT), "check", *args], input=text, capture_output=True, text=True, check=False
    )


def errors(done: subprocess.CompletedProcess[str]) -> list[str]:
    """The ``error`` lines of a lint run."""
    return [ln for ln in (done.stdout + done.stderr).splitlines() if ln.startswith("error")]


def test_the_linter_is_not_vacuous() -> None:
    bad = "\n".join(
        [
            "# TYPE llm_ingestion_workers_x counter",
            'llm_ingestion_workers_x{domain="llm",service="llm-ingestion-workers",'
            'environment="test",tenant_id="t"} 1',
            "# TYPE llm_ingestion_workers_hold_wait gauge",
            'llm_ingestion_workers_hold_wait{domain="llm",service="llm-ingestion-workers",'
            'environment="test"} 1',
        ]
    )
    assert lint(bad).returncode != 0


async def test_both_real_scrapes_pass_the_platform_linter(stack: Stack) -> None:  # noqa: F811
    ops, runtime = await run_and_scrape(stack, "wb-lint")

    # the ops endpoint: clean under check and under check --strict
    plain = lint(ops)
    assert plain.returncode == 0 and " 0 errors" in plain.stdout + plain.stderr, plain.stdout
    strict = lint(ops, "--strict", "--allow-proposed-owner", LIBRARY_OWNERS)
    assert strict.returncode == 0, strict.stdout + strict.stderr

    # the runtime endpoint: only the SDK's temporal_* names are unclassified (IWD-12)
    for run in (lint(runtime), lint(runtime, "--strict", "--allow-proposed-owner", LIBRARY_OWNERS)):
        found = errors(run)
        assert found, "the SDK's temporal_* finding vanished: update IWD-12"
        assert all(
            re.match(r"error \[namespace\] temporal_\w+: unclassified name", e) for e in found
        )

    # every sample of every platform_*, llm_* and temporal_* family carries the central labels
    for text, minimum in ((ops, 10), (runtime, 10)):
        own = [ln for ln in text.splitlines() if ln.startswith(("platform_", "llm_", "temporal_"))]
        assert len(own) > minimum, "too few samples to prove anything"
        for line in own:
            for label in CENTRAL:
                assert label in line, f"{label} missing from: {line[:140]}"

    # all 14 metrics of LLD 14.1 were scraped, each on its side
    app = ("activity_duration_seconds", "activity_outcomes_total", "parse_pages_total",
           "slots_in_use", "engine_info")  # fmt: skip
    flow = ("hold_waits_total", "hold_wait_seconds", "admission_waits_total", "workflow_ends_total",
            "cancel_ack_seconds", "cancel_ack_timeouts_total", "gone_total",
            "continue_as_new_total", "erase_passes_total")  # fmt: skip
    assert all(PREFIX + n in ops for n in app) and len(app) + len(flow) == 14
    assert all(PREFIX + n in runtime for n in flow)


def series(text: str, name: str, **labels: str) -> list[str]:
    """The lines of ``name`` that carry every ``label="value"`` given."""
    want = [f'{k}="{v}"' for k, v in labels.items()]
    return [
        ln
        for ln in text.splitlines()
        if re.match(rf"{name}[{{ ]", ln) and all(w in ln for w in want)
    ]


async def test_the_series_the_queue_alerts_and_the_control_queue_slo_read_are_on_the_scrape(
    stack: Stack,  # noqa: F811
) -> None:
    """W8.1, W8.3: names, labels and units as ``deploy/alerts/`` and the metric registry assume."""
    _, runtime = await run_and_scrape(stack, "wh-alert-series")
    service = {"service": "llm-ingestion-workers"}

    # IWAL-2 and the SLO: schedule-to-start per queue, in milliseconds (the runtime's default),
    # with a bucket edge at 5 s for the SLO and one at 100 s above the 30 s bound
    for queue in ("llm-ingestion-control", "llm-ingestion"):
        edges = {
            m.group(1)
            for ln in series(
                runtime,
                "temporal_activity_schedule_to_start_latency_bucket",
                task_queue=queue,
                **service,
            )  # fmt: skip
            if (m := re.search(r'le="([^"]+)"', ln))
        }
        assert {"5000", "100000", "+Inf"} <= edges, (queue, sorted(edges))

    # IWAL-4: an activity poller series per queue the pod serves, and IWAL-1's denominator
    for queue in ("llm-ingestion", "llm-ingestion-control"):
        assert series(
            runtime,
            "temporal_num_pollers",
            poller_type="activity_task",
            task_queue=queue,
            **service,
        ), queue
    assert series(runtime, "temporal_workflow_task_execution_latency_count", **service)
