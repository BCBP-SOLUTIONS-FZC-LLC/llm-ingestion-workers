"""W8.7: the nightly replay of sampled live histories, on a real Temporal dev server.

Real runs with the encrypting payload codec (the real engine on real Postgres), then
``commands.replay_live`` reads a sample of the closed ones back and replays them with this build's
workflow code and the codec key. It proves the job: that it reads histories whose payloads are
encrypted, that a replay that still matches passes and one that does not is found and named by id,
and that the audit record holds ids and counts only. It does not prove a run against the shared
cluster (the namespace is the cluster operator's) or that the authorizer lets the job's
certificate read histories (IOQ-2).
"""

from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path

import pytest
from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment

from llm_ingestion_workers.codec.failure import build_data_converter
from llm_ingestion_workers.codec.payload_codec import StaticKeyProvider
from llm_ingestion_workers.operator import commands
from llm_ingestion_workers.operator.audit import AuditLog
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.registry import WORKFLOWS
from tests.integration.stack import Stack
from tests.integration.support_erase import erase_input, erase_workers, start_erase
from tests.integration.support_ingest import (
    ingest_input,
    local_server,
    real_workers,
    start_ingest,
)
from tests.replay import changed_orders

pytestmark = pytest.mark.integration

CONVERTER = build_data_converter(StaticKeyProvider({"k1": b"k" * 32}, "k1"))
OTHER = build_data_converter(StaticKeyProvider({"k1": b"x" * 32}, "k1"))


async def run_live_workflows(env: WorkflowEnvironment, stack: Stack) -> tuple[str, str]:
    """A quiet ingest (the version never arrived: ``gone``) and a document erase, both closed."""
    client = Client(
        env.client.service_client, namespace=env.client.namespace, data_converter=CONVERTER
    )
    d = await stack.doc()
    ghost = (await stack.doc()).document  # an id nothing knows
    v = await stack.version(d, 1, "received", placed=False)
    async with real_workers(client, stack), erase_workers(client, stack):
        ingest = await start_ingest(client, ingest_input(d, ghost))
        assert await ingest.result() == names.END_GONE
        erase = await start_erase(client, erase_input(d, "document_version", v))
        assert await erase.result() == names.END_ERASED
    return ingest.id, erase.id


async def sampled(
    client: Client, audit: AuditLog, workflows: dict[str, type], converter: object, want: int
) -> commands.ReplayReport:
    """Visibility lags a close by a moment: ask until the sample has what the run knows is there."""
    for _ in range(100):
        report = await commands.replay_live(
            client,
            audit,
            workflows,
            converter,
            hours=1,  # type: ignore[arg-type]
        )
        if sum(report.sampled.values()) >= want:
            return report
        await asyncio.sleep(0.1)
    pytest.fail("the sample never held the closed runs")


async def test_a_sample_of_real_encrypted_histories_replays_and_a_broken_build_is_found(
    stack: Stack, tmp_path: Path
) -> None:
    audit_file = tmp_path / "audit"
    audit = AuditLog(str(audit_file), actor="nightly")
    async with local_server() as env:
        ingest_id, erase_id = await run_live_workflows(env, stack)
        mine = {k: WORKFLOWS[k] for k in (names.INGEST_WORKFLOW, names.ERASE_WORKFLOW)}

        report = await sampled(env.client, audit, mine, CONVERTER, want=2)
        assert report.ok and report.sampled == {names.INGEST_WORKFLOW: 1, names.ERASE_WORKFLOW: 1}

        # a build whose ingest workflow issues another command first: found, and named by id
        broken = {**mine, names.INGEST_WORKFLOW: changed_orders.ExtraCommand}
        found = await commands.replay_live(env.client, audit, broken, CONVERTER, hours=1)
        assert found.failed == {names.INGEST_WORKFLOW: [ingest_id]}
        assert not found.ok

        # a key that is not the one the payloads were sealed with replays nothing: not a pass
        wrong = await commands.replay_live(env.client, audit, mine, OTHER, hours=1)
        assert sorted(i for ids in wrong.failed.values() for i in ids) == sorted(
            [ingest_id, erase_id]
        )

        # the sample is bounded and random: ``limit`` caps it
        one = await commands.replay_live(
            env.client, audit, mine, CONVERTER, hours=1, limit=1, rng=random.Random(1)
        )
        assert one.ok and sum(one.sampled.values()) == 2  # one per type, each type has one run

    records = [json.loads(x) for x in audit_file.read_text().splitlines()]
    assert {r["command"] for r in records} == {"replay-live"}
    failed = [r for r in records if r["result"] == "failed"]
    assert [r["failed"] for r in failed] == [1, 2]  # the broken build, then the wrong key
    text = audit_file.read_text()
    assert ingest_id not in text and erase_id not in text, "no workflow id in the record (IWD-6)"
    assert all(isinstance(v, str | int | list) for r in records for v in r.values())


async def test_the_command_line_the_chart_runs_replays_the_pods_own_role(
    stack: Stack, tmp_path: Path
) -> None:
    """``python -m llm_ingestion_workers.operator --audit-file - replay-live``, as the CronJob runs it:
    the role, the certificate-less local address and the codec key file come from the environment."""
    import os
    import subprocess
    import sys

    key = tmp_path / "k1"
    key.write_bytes(b"k" * 32)
    async with local_server() as env:
        ingest_id, erase_id = await run_live_workflows(env, stack)
        host = env.client.service_client.config.target_host

        async def cli(role: str) -> subprocess.CompletedProcess[str]:
            child_env = {
                "PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", ""),
                "APP_ENV": "test", "WORKER_ROLE": role, "TEMPORAL_ADDRESS": host,
                "PAYLOAD_CODEC_KEY_ID": "k1", "PAYLOAD_CODEC_KEY_PATH": str(key),
            }  # fmt: skip
            argv = [sys.executable, "-m", "llm_ingestion_workers.operator", "--audit-file", "-"]
            argv += ["replay-live", "--hours", "1", "--limit", "5"]
            return await asyncio.to_thread(
                subprocess.run, argv, env=child_env, capture_output=True, text=True, check=False
            )

        for _ in range(100):  # visibility lags the close by a moment
            erase = await cli("erase")
            if "EraseScopeWorkflow: 1 sampled" in erase.stdout:
                break
            await asyncio.sleep(0.2)
        assert erase.returncode == 0, erase.stderr
        assert "EraseScopeWorkflow: 1 sampled, 0 failed" in erase.stdout
        assert "IngestVersionWorkflow" not in erase.stdout, (
            "the erase pod replays only its own role"
        )
        ingest = await cli("ingest")
        assert (
            ingest.returncode == 0 and "IngestVersionWorkflow: 1 sampled, 0 failed" in ingest.stdout
        )
    assert ingest_id and erase_id
