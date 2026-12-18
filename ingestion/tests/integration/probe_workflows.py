"""Workflows for integration tests that must stay free of heavy imports (the sandbox loads them)."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE


@workflow.defn(name="ControlProbeWorkflow")
class ControlProbe:
    """Holds the one work slot, then runs three real control activities and returns."""

    @workflow.run
    async def run(self, tenant: str, version: str) -> list[str]:
        workflow.start_activity(
            "chunk",
            task_queue=INGEST_QUEUE,
            start_to_close_timeout=timedelta(minutes=10),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        await workflow.sleep(2)  # the blocker has taken the slot by now
        out = []
        for name, args in (
            ("version_state", [tenant, version]),
            ("record_hold", [tenant, version, "gateway_quota"]),
            (
                "quarantine_version",
                [tenant, version, "stage_failure", "chunk", "stage_timeout", ""],
            ),
        ):
            r = await workflow.execute_activity(
                name,
                args=args,
                task_queue=INGEST_CONTROL_QUEUE,
                start_to_close_timeout=timedelta(seconds=30),
            )
            out.append(r["kind"] if isinstance(r, dict) else r.kind)
        return out
