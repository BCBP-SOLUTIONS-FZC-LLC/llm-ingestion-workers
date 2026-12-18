"""W8.1: IWAL-1 reads ``failure_reason="NonDeterminismError"`` (``deploy/alerts/``,
``docs/observability/metric-registry.md``). A real non-determinism on a real dev server is counted
with that label. Nothing is scripted. The queue series of IWAL-2 and IWAL-4 are in
``test_metrics_lint.py``, on the real worker's scrape (one worker start per module).
"""

from __future__ import annotations

import asyncio
import os
import re
import urllib.request

import pytest
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from tests.integration import nondet_probe
from tests.support_wb import free_port

pytestmark = pytest.mark.integration


def series(text: str, name: str, **labels: str) -> list[str]:
    """The lines of ``name`` that carry every ``label="value"`` given."""
    want = [f'{k}="{v}"' for k, v in labels.items()]
    return [
        ln
        for ln in text.splitlines()
        if re.match(rf"{name}[{{ ]", ln) and all(w in ln for w in want)
    ]


async def test_a_real_non_determinism_is_counted_with_the_reason_iwal_1_matches() -> None:
    port = free_port()
    runtime = Runtime(
        telemetry=TelemetryConfig(
            metrics=PrometheusConfig(bind_address=f"127.0.0.1:{port}"),
            global_tags={"service": "llm-ingestion-workers"},
        )
    )
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(
        download_dest_dir=dest, runtime=runtime
    ) as env:
        async with Worker(
            env.client,
            task_queue="nondet",
            workflows=[nondet_probe.Nondet],
            activities=[nondet_probe.noop],
            workflow_runner=UnsandboxedWorkflowRunner(),  # the probe keeps a counter across replays
            max_cached_workflows=0,  # every task replays from history
        ):
            nondet_probe.RUNS[0] = 0
            h = await env.client.start_workflow(
                nondet_probe.Nondet.run, id="nondet-probe", task_queue="nondet"
            )
            text = ""
            for _ in range(100):
                await asyncio.sleep(0.2)
                text = await asyncio.to_thread(
                    lambda: (
                        urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics").read().decode()
                    )
                )
                if series(text, "temporal_workflow_task_execution_failed"):
                    break
            await h.terminate()
    hits = series(
        text,
        "temporal_workflow_task_execution_failed",
        failure_reason="NonDeterminismError",
        service="llm-ingestion-workers",
    )
    assert hits and 'task_queue="nondet"' in hits[0] and 'workflow_type="NondetProbe"' in hits[0]
